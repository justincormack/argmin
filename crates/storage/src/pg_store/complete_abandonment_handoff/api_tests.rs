// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::io::Write;
use std::process::{Command, Stdio};

#[test]
fn staging_abandonment_handoff_api_is_consuming_opaque_and_not_cleanup_authority() {
    let owner = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/pg_store/complete_abandonment_handoff.rs");
    let fixture = include_str!("api_fixture.rs").replace("OWNER_PATH", owner.to_str().unwrap());
    for (name, probe, diagnostic) in [
        ("peering-preflight", "let mut preflight = complete.nominate_part_preflight(nomination).unwrap_or_else(|_| panic!()); let _ = preflight.inspect_all(current);", None),
        ("peering-preflight-detach", "let preflight = complete.nominate_part_preflight(nomination).unwrap_or_else(|_| panic!()); let _ = preflight.source;", Some("E0616")),
        ("peering-preflight-install", "let preflight = complete.nominate_part_preflight(nomination).unwrap_or_else(|_| panic!()); let _ = preflight.install();", Some("E0599")),
        ("remote-terminal-effects", "let mut terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.release_retained_finalizer_reservation(); let _ = terminal.retire(); let _ = (terminal.retained_finalizer_reservation_observation(), terminal.slot_retirement_observation());", None),
        ("remote-terminal-release-renew", "let mut terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.release_retained_finalizer_reservation(Instant::now());", Some("E0061")),
        ("remote-terminal-retire-reconnect", "let mut terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.retire(session);", Some("E0061")),
        ("remote-terminal-retire-renew", "let mut terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.retire(Instant::now());", Some("E0061")),
        ("remote-preterminal-release", "let _ = remote.release_retained_finalizer_reservation();", Some("E0599")),
        ("remote-preterminal-retire", "let _ = remote.retire();", Some("E0599")),
        ("remote-publish-apply", "let _ = remote.publish(); let _ = remote.apply_remote(replica); let _ = remote.apply_embedded_replica(NodeId); let _ = remote.cleanup_application(NodeId);", None),
        ("remote-terminal", "let terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = (terminal.source_id(), terminal.cleanup_id(), terminal.cleanup_application(NodeId));", None),
        ("remote-terminal-retry", "let failure = remote.into_terminal().err().unwrap(); let _ = failure.error(); let _ = failure.into_prepared().publish();", None),
        ("remote-terminal-reuse", "let _ = remote.into_terminal(); let _ = remote.into_terminal();", Some("E0382")),
        ("remote-terminal-detach", "let terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.owner;", Some("E0616")),
        ("remote-terminal-binding", "let terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.binding;", Some("E0616")),
        ("remote-terminal-reset", "let terminal = remote.into_terminal().unwrap_or_else(|_| panic!()); let _ = terminal.into_prepared();", Some("E0599")),
        ("remote-publish-renew", "let _ = remote.publish(Instant::now());", Some("E0061")),
        ("remote-apply-reconnect", "let _ = remote.apply_remote(replica, session);", Some("E0061")),
        ("remote-prepare", "let _ = complete.prepare_part_cleanup_remote(replica, session);", None),
        ("remote-install", "let _ = remote.install(); let _ = remote.cleanup_installation();", None),
        ("remote-reuse", "let _ = complete.prepare_part_cleanup_remote(replica, session); let _ = complete.prepare_part_cleanup_remote(replica, session);", Some("E0382")),
        ("remote-reconnect", "let _ = remote.install(session);", Some("E0061")),
        ("remote-renew", "let _ = remote.install(Instant::now());", Some("E0061")),
        ("remote-extract", "let _ = remote.prepared;", Some("E0616")),
        ("remote-binding", "let _ = remote.binding;", Some("E0616")),
        ("remote-clone", "let _ = RemotePreparedAbandonedPart::clone(&remote);", Some("E0277")),
        ("remote-detach", "let _ = remote.into_submission();", Some("E0599")),
        ("remote-attempt", "let _ = RemotePartInstallationAttempt { binding: panic!(), bytes: vec![], observation: panic!(), previous: AbandonedPartInstallationObservation::NoAttemptObserved };", Some("E0451")),
        ("consume", "let _ = owner.into_abandoned();", None),
        ("prepare", "let _ = complete.prepare_part_cleanup(section);", None),
        ("install", "let _ = prepared.install_cleanup(section); let _ = prepared.cleanup_installation();", None),
        ("publish", "let _ = prepared.publish_cleanup(section); let _ = prepared.cleanup_publication();", None),
        ("apply", "let _ = prepared.apply_cleanup_embedded(section, NodeId); let _ = prepared.cleanup_application(NodeId);", None),
        ("apply-remote", "let _ = prepared.apply_cleanup_remote(section, replica);", None),
        ("renew-remote", "let _ = prepared.apply_cleanup_remote(section, replica, std::time::Instant::now());", Some("E0061")),
        ("extract-remote-attempt", "let _ = prepared.remote_application_attempt(section, replica);", Some("E0599")),
        ("reset-application", "prepared.applications.clear();", Some("E0616")),
        ("detach-application", "let _ = prepared.application_request(NodeId);", Some("E0599")),
        ("cleanup-terminal", "let _ = prepared.into_terminal();", None),
        ("cleanup-terminal-observe", "let _ = (terminal.source_id(), terminal.cleanup_id(), terminal.work(), terminal.require_valid(), terminal.cleanup_application(NodeId));", None),
        ("cleanup-terminal-retry", "let _ = terminal_failure.into_prepared();", None),
        ("cleanup-terminal-reuse", "let _ = prepared.into_terminal(); let _ = prepared.into_terminal();", Some("E0382")),
        ("cleanup-terminal-retry-twice", "let _ = terminal_failure.into_prepared(); let _ = terminal_failure.into_prepared();", Some("E0382")),
        ("cleanup-terminal-mint", "let _ = AbandonedPartTerminalHandoff { owner: prepared, work: panic!(), retained_finalizer_reservation: TerminalReservationObservation::NoAttemptObserved, retirement: TerminalSlotRetirementObservation::NoAttemptObserved, remote_retirement_session: None };", Some("E0451")),
        ("cleanup-terminal-closed-retirement", "let _ = terminal.retire_embedded(section); let _ = terminal.slot_retirement_observation();", None),
        ("cleanup-terminal-remote-retirement", "let _ = terminal.retire_remote(replica, session);", None),
        ("cleanup-terminal-remote-renew", "let _ = terminal.retire_remote(replica, session, Instant::now());", Some("E0061")),
        ("cleanup-terminal-remote-reset", "terminal.remote_retirement_session = None;", Some("E0616")),
        ("cleanup-preterminal-remote-retirement", "let _ = prepared.retire_remote(replica, session);", Some("E0599")),
        ("cleanup-terminal-retirement-renew", "let _ = terminal.retire_embedded(section, Instant::now());", Some("E0061")),
        ("cleanup-terminal-retirement-reset", "terminal.retirement = TerminalSlotRetirementObservation::NoAttemptObserved;", Some("E0616")),
        ("cleanup-terminal-retirement-permit", "let _ = AbandonedPartRetirement { route: panic!(), request: panic!(), cutoff: panic!(), observation: panic!() };", Some("E0451")),
        ("cleanup-terminal-retirement-extract", "let _ = terminal.retirement_permit();", Some("E0599")),
        ("cleanup-preterminal-retirement", "let _ = prepared.retire_embedded(section);", Some("E0599")),
        ("cleanup-terminal-finalizer-release", "let _ = terminal.release_retained_finalizer_reservation(); let _ = terminal.retained_finalizer_reservation_observation();", None),
        ("cleanup-terminal-inspect", "let _ = terminal.inspect_retained_custody(section);", None),
        ("cleanup-inspection-not-retirement", "let observation = terminal.inspect_retained_custody(section).unwrap_or_else(|_| panic!()); let _ = observation.retire_pending();", Some("E0599")),
        ("cleanup-preterminal-finalizer-release", "let _ = prepared.release_retained_finalizer_reservation();", Some("E0599")),
        ("cleanup-terminal-reset-release", "terminal.retained_finalizer_reservation = TerminalReservationObservation::NoAttemptObserved;", Some("E0616")),
        ("cleanup-terminal-release-args", "let _ = terminal.release_retained_finalizer_reservation(replica);", Some("E0061")),
        ("cleanup-terminal-release-permit", "let _ = AbandonedPartFinalizerRelease { route: panic!(), cleanup: panic!(), cutoff: panic!(), observation: panic!() };", Some("E0451")),
        ("cleanup-terminal-extract-release-permit", "let _ = terminal.release_permit();", Some("E0599")),
        ("cleanup-terminal-clone", "let _ = AbandonedPartTerminalHandoff::clone(&terminal);", Some("E0277")),
        ("cleanup-terminal-extract", "let _ = terminal.owner;", Some("E0616")),
        ("cleanup-terminal-reverse", "let _ = terminal.into_prepared();", Some("E0599")),
        ("cleanup-terminal-reset", "let _ = terminal.into_publication_sender();", Some("E0599")),
        ("cleanup-terminal-release", "let _ = terminal.release_command_reservation();", Some("E0599")),
        ("cleanup-terminal-retire", "let _ = terminal.retire_quiescent_pending();", Some("E0599")),
        ("mint-publication", "let _ = AbandonedPartPublication { source: &complete, candidate: panic!(), installation: panic!() };", Some("E0451")),
        ("reset-publication", "prepared.publication = PublicationObservation::NoAttemptObserved;", Some("E0616")),
        ("publication-submission", "let _ = prepared.into_publication_sender();", Some("E0599")),
        ("reset-installation", "prepared.installation = AbandonedPartInstallationObservation::NoAttemptObserved;", Some("E0616")),
        ("mint-installation", "let _ = AbandonedPartInstallation { source: &complete, candidate: panic!(), observation: panic!() };", Some("E0451")),
        ("retry-preparation", "let _ = failed.into_handoff();", None),
        ("observe-preparation", "let _ = (prepared.source_id(), prepared.cleanup_id(), prepared.prefix(), prepared.require_valid());", None),
        ("extract-preparation", "let _ = prepared.candidate;", Some("E0616")),
        ("extract-preparation-source", "let _ = prepared.owner;", Some("E0616")),
        ("clone-preparation", "let _ = PreparedAbandonedPart::clone(&prepared);", Some("E0277")),
        ("mint-permit", "let _ = AbandonedPartPreparation { owner: &complete };", Some("E0451")),
        ("reuse-handoff", "let _ = complete.prepare_part_cleanup(section); let _ = complete.prepare_part_cleanup(section);", Some("E0382")),
        ("extract-submission", "let _ = prepared.into_submission();", Some("E0599")),
        ("return-failed", "let _ = failure.into_abandonment();", None),
        (
            "observe",
            "let _ = (complete.id(), complete.confirmed_peers(), complete.require_valid());",
            None,
        ),
        (
            "literal",
            "let _ = CompleteAbandonmentHandoff { owner };",
            Some("E0451"),
        ),
        ("extract", "let _ = complete.owner;", Some("E0616")),
        (
            "clone",
            "let _ = CompleteAbandonmentHandoff::clone(&complete);",
            Some("E0277"),
        ),
        (
            "reuse",
            "let _ = owner.into_abandoned(); let _ = owner.into_abandoned();",
            Some("E0382"),
        ),
        (
            "retry-failure-twice",
            "let _ = failure.into_abandonment(); let _ = failure.into_abandonment();",
            Some("E0382"),
        ),
        (
            "reverse",
            "let _ = complete.into_abandonment();",
            Some("E0599"),
        ),
        (
            "submission",
            "let _ = complete.into_submission();",
            Some("E0599"),
        ),
        (
            "terminal",
            "let _ = complete.into_terminal();",
            Some("E0599"),
        ),
    ] {
        let dir = test_util::tempdir();
        let mut child = Command::new("rustc")
            .args([
                "--edition=2024",
                "--crate-type=lib",
                "--emit=metadata",
                "--crate-name",
                "abandonment_handoff_api",
                "--out-dir",
            ])
            .arg(dir.path())
            .arg("-")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(fixture.replace("PROBE", probe).as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        match diagnostic {
            None => assert!(output.status.success(), "{name}: {stderr}"),
            Some(code) => {
                assert!(!output.status.success(), "{name} unexpectedly compiled");
                assert!(stderr.contains(code), "{name}: {stderr}");
            }
        }
    }
}
