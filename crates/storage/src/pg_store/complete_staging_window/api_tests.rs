// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Batch independent probes of the real owner modules by diagnostic class.
//! Successful probes compile separately; each negative needs its own error at
//! its own source line. One failure cannot conceal another probe becoming legal.
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Output, Stdio};

#[path = "api_cases.rs"]
mod cases;
use cases::CASES;

// Bound diagnostic output and repeated parsing. Nextest, not a private worker
// pool, controls compiler concurrency through these separately named tests.
const BATCH_SIZE: usize = 16;

macro_rules! groups {
    ($($name:ident => $code:expr),+ $(,)?) => {
        const GROUPS: &[Option<&str>] = &[$($code),+];
        $(#[test]
        fn $name() { check_group($code); })+
    };
}
groups! {
    staging_window_handoff_api_valid_operations => None,
    staging_window_handoff_api_consuming_operations => Some("E0382"),
    staging_window_handoff_api_argument_boundaries => Some("E0061"),
    staging_window_handoff_api_unavailable_operations => Some("E0599"),
    staging_window_handoff_api_private_fields => Some("E0616"),
    staging_window_handoff_api_private_construction => Some("E0451"),
    staging_window_handoff_api_private_methods => Some("E0624"),
    staging_window_handoff_api_trait_bounds => Some("E0277"),
    staging_window_handoff_api_private_types => Some("E0603"),
    staging_window_handoff_api_type_boundaries => Some("E0308"),
    staging_window_handoff_api_exclusive_reservation => Some("E0499"),
    staging_window_handoff_api_reservation_lifetime => Some("E0597"),
}

#[test]
fn staging_window_handoff_api_inventory_is_exhaustively_assigned() {
    let mut names = BTreeSet::new();
    for &(name, _, diagnostic) in CASES {
        assert!(names.insert(name), "duplicate probe: {name}");
        assert_eq!(
            GROUPS.iter().filter(|group| **group == diagnostic).count(),
            1,
            "{name}: diagnostic must have exactly one scheduled group"
        );
    }
    for group in GROUPS {
        assert!(
            CASES.iter().any(|case| case.2 == *group),
            "empty group: {group:?}"
        );
    }
}

fn check_group(diagnostic: Option<&str>) {
    let owner = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src/pg_store/complete_staging_window.rs");
    let fixture = include_str!("api_fixture.rs").replace("OWNER_PATH", owner.to_str().unwrap());
    let (prefix, tail) = fixture.split_once("/* PROBES_BEGIN */").unwrap();
    let (template, suffix) = tail.split_once("/* PROBES_END */").unwrap();
    assert_eq!(template.matches("PROBE").count(), 1);
    let template = template
        .lines()
        .map(str::trim)
        .collect::<Vec<_>>()
        .join(" ");
    let selected = CASES
        .iter()
        .filter(|case| case.2 == diagnostic)
        .collect::<Vec<_>>();
    assert!(!selected.is_empty());
    let dir = test_util::tempdir();
    for batch in selected.chunks(BATCH_SIZE) {
        let mut source = format!("{prefix}\n");
        let mut expected = BTreeMap::new();
        for &&(name, probe, code) in batch {
            let line = source.bytes().filter(|b| *b == b'\n').count() + 1;
            let probe = prepare_probe(name, probe);
            assert!(
                !probe.contains('\n'),
                "{name}: keep each probe on one diagnostic line"
            );
            source.push_str(
                &template
                    .replace(
                        "fn probe<",
                        &format!("fn probe_{}<", name.replace('-', "_")),
                    )
                    .replace("PROBE", &probe),
            );
            source.push('\n');
            if let Some(code) = code {
                assert!(expected.insert(line, (name, code)).is_none());
            }
        }
        source.push_str(suffix);
        let output = compile(&source, dir.path());
        let stderr = String::from_utf8(output.stderr).unwrap();
        let names = batch.iter().map(|case| case.0).collect::<Vec<_>>();
        if diagnostic.is_none() {
            assert!(output.status.success(), "{names:?}: {stderr}");
        } else {
            assert!(
                !output.status.success(),
                "{names:?}: invalid probes compiled"
            );
            require_diagnostics(&stderr, &expected)
                .unwrap_or_else(|error| panic!("{names:?}: {error}\n{stderr}"));
        }
    }
}

fn compile(source: &str, out_dir: &std::path::Path) -> Output {
    let mut child = Command::new("rustc")
        .args([
            "--edition=2024",
            "--crate-type=lib",
            "--emit=metadata",
            "--error-format=short",
            "--crate-name",
            "window_handoff_api",
            "--out-dir",
        ])
        .arg(out_dir)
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
        .write_all(source.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

fn require_diagnostics(
    stderr: &str,
    expected: &BTreeMap<usize, (&str, &str)>,
) -> Result<(), String> {
    let mut observed = BTreeSet::new();
    for diagnostic in stderr.lines() {
        if diagnostic.starts_with("error: aborting due to ") {
            continue;
        }
        if !(diagnostic.starts_with("error") || diagnostic.contains(": error")) {
            continue;
        }
        // Errors in shared fixture/production code are not negative evidence.
        let Some(position) = diagnostic.strip_prefix("<anon>:") else {
            return Err(format!("error outside a probe: {diagnostic}"));
        };
        let mut fields = position.splitn(3, ':');
        let line = fields.next().and_then(|s| s.parse::<usize>().ok());
        let column = fields.next().and_then(|s| s.parse::<usize>().ok());
        let message = fields.next().unwrap_or_default().trim_start();
        let Some(line) = line.filter(|_| column.is_some()) else {
            return Err(format!("unrecognized error diagnostic: {diagnostic}"));
        };
        let Some(&(name, required)) = expected.get(&line) else {
            return Err(format!(
                "error outside a probe at line {line}: {diagnostic}"
            ));
        };
        // Rustc can additionally report an unnumbered private-type error for a
        // private-field construction. It never substitutes for the required
        // coded error at this exact probe, checked below and after the loop.
        if message.starts_with("error:") {
            continue;
        }
        let Some((code, _)) = message
            .strip_prefix("error[")
            .and_then(|s| s.split_once("]:"))
        else {
            return Err(format!("unrecognized error diagnostic: {diagnostic}"));
        };
        if code != required {
            return Err(format!("{name}: expected {required}, got {code}"));
        }
        observed.insert(line);
    }
    for (&line, &(name, code)) in expected {
        if !observed.contains(&line) {
            return Err(format!(
                "{name}: missing independent {code} diagnostic at line {line}"
            ));
        }
    }
    Ok(())
}

#[test]
fn staging_window_handoff_api_batch_requires_each_negative_independently() {
    let dir = test_util::tempdir();
    let expected = BTreeMap::from([(1, ("first", "E0308")), (2, ("second", "E0308"))]);
    let output = compile(
        "fn first() { let _: u8 = \"bad\"; }\nfn second() { let _: u8 = \"bad\"; }\n",
        dir.path(),
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    require_diagnostics(&stderr, &expected).unwrap();
    require_diagnostics(
        &format!("{stderr}\n<anon>:1:1: error: additional private-type error\n"),
        &expected,
    )
    .unwrap();
    assert!(
        require_diagnostics("<anon>:1:1: error: unnumbered error only\n", &expected)
            .unwrap_err()
            .contains("first: missing independent E0308")
    );
    // The first still fails with the same code, but cannot hide a legal second.
    let output = compile(
        "fn first() { let _: u8 = \"bad\"; }\nfn second() { let _: u8 = 1; }\n",
        dir.path(),
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(require_diagnostics(&stderr, &expected)
        .unwrap_err()
        .contains("second: missing independent E0308"));
    assert!(
        require_diagnostics("<anon>:1:1: error[E0616]: wrong error\n", &expected)
            .unwrap_err()
            .contains("expected E0308, got E0616")
    );
    assert!(
        require_diagnostics("<anon>:3:1: error[E0308]: fixture failure\n", &expected)
            .unwrap_err()
            .contains("outside a probe")
    );
    assert!(
        require_diagnostics("owner.rs:1:1: error[E0308]: owner failure\n", &expected)
            .unwrap_err()
            .contains("outside a probe")
    );
}

fn prepare_probe(name: &str, probe: &str) -> String {
    if name.starts_with("promotion-rejected-") {
        format!("let window = crate::node_runtime::pg_store::payload_staging::RemoteStreamIntroductionWindow::fixture(); let failure = window.start_buffered_upload_part(4, |_| false, |_| Ok::<_, ()>((vec![], 0))).err().unwrap().into_before_append().ok().unwrap(); {probe}")
    } else if name.starts_with("promotion-canceled-") {
        format!("let window = crate::node_runtime::pg_store::payload_staging::RemoteStreamIntroductionWindow::fixture(); let outcome = window.promote_buffered_put(4, |_| false, |_| Ok::<_, ()>((vec![], 0))).ok().unwrap(); let canceled = outcome.into_parked().err().unwrap(); {probe}")
    } else if name.starts_with("part-remote-reinspection")
        || name.starts_with("stream-part-contender-remote")
    {
        format!("let s = confirmed.prepare_stream_part_remote(client, session, expected).ok().unwrap(); let p = s.bind_remote_terminal(&crate::StreamPartFinalizeInput::fixture(), None, scope).ok().unwrap(); let terminal = p.prepare(client, session).ok().unwrap(); {probe}")
    } else if name.starts_with("stream-part-reinspection")
        || name.starts_with("stream-part-contender")
    {
        format!("let snapshot = confirmed.prepare_stream_part_embedded(section, expected).ok().unwrap(); let terminal = snapshot.prepare_terminal_in_scope(section, &crate::StreamPartFinalizeInput::fixture(), None, scope).ok().unwrap(); {probe}")
    } else if name.starts_with("remote-stream-request") {
        format!("let snapshot = confirmed.prepare_stream_put_remote(client, session, expected).ok().unwrap(); let request = snapshot.into_remote_request(|_, _| Ok::<_, ()>((crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}, crate::CommittedObjectEncryption, ()))); {probe}")
    } else if name.starts_with("remote-stream-terminal")
        || name.starts_with("remote-stream-publication")
        || name.starts_with("remote-stream-application")
    {
        format!("let p = confirmed.prepare_stream_put_remote(client, session, expected).ok().unwrap(); let input = crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}; let evidence = crate::CommittedObjectEncryption; {probe}")
    } else if name.starts_with("stream-put-request") {
        format!("let snapshot = confirmed.prepare_stream_put_embedded(section, expected).ok().unwrap(); let request = snapshot.into_request(|_, _| Ok::<_, ()>((crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}, crate::CommittedObjectEncryption, ()))); {probe}")
    } else if name.starts_with("stream-put-contender") {
        format!("let snapshot = confirmed.prepare_stream_put_embedded(section, expected).ok().unwrap(); let waiting = snapshot.into_reinspection(); {probe}")
    } else if name.starts_with("stream-put-finish") || name.starts_with("stream-put-reinspection") {
        format!("let snapshot = confirmed.prepare_stream_put_embedded(section, expected).ok().unwrap(); let prepared = snapshot.prepare_terminal_embedded(section, &crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}, &crate::CommittedObjectEncryption).ok().unwrap(); {probe}")
    } else if name.starts_with("encryption-loop") {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); let payload = prepared.bind_ciphertext(Vec::new(), crate::CommittedObjectEncryption).ok().unwrap(); let request = payload.into_acknowledged().ok().unwrap().into_request(crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}, |_| Ok::<(), ()>(())); {probe}")
    } else if name.starts_with("encryption-finish") {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); let payload = prepared.bind_ciphertext(Vec::new(), crate::CommittedObjectEncryption).ok().unwrap(); let inspected = payload.into_acknowledged().ok().unwrap().inspect_embedded(section).ok().unwrap(); let terminal = inspected.prepare_terminal_embedded(section, &crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}).ok().unwrap(); {probe}")
    } else if name.starts_with("encryption-drain-") {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); let payload = prepared.bind_ciphertext(Vec::new(), crate::CommittedObjectEncryption).ok().unwrap(); let captured = payload.into_acknowledged().ok().unwrap().inspect_contender_embedded(section).ok().unwrap(); let mut drain = captured.into_embedded_drain(section).ok().unwrap(); {probe}")
    } else if name.starts_with("encryption-publication-") {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); let payload = prepared.bind_ciphertext(Vec::new(), crate::CommittedObjectEncryption).ok().unwrap(); let inspected = payload.into_acknowledged().ok().unwrap().inspect_embedded(section).ok().unwrap(); let terminal = inspected.prepare_terminal_embedded(section, &crate::StreamPutCommitInput {{ encryption: crate::ObjectEncryption }}).ok().unwrap(); let mut publication = terminal.into_submission().into_publication().ok().unwrap(); {probe}")
    } else if name.starts_with("encryption-terminal-")
        || name.starts_with("encryption-install-")
        || name.starts_with("encryption-prepared-")
        || name.starts_with("encryption-contender-remote")
    {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); let payload = prepared.bind_ciphertext(Vec::new(), crate::CommittedObjectEncryption).ok().unwrap(); {probe}")
    } else if name.starts_with("encryption-") && name != "encryption-writer-reuse" {
        format!("let writer = prepared_intro.release_primary(owned_section).ok().unwrap(); let prepared = writer.prepare_encryption(4).ok().unwrap(); {probe}")
    } else if name.starts_with("direct-remote-terminal")
        || name.starts_with("direct-remote-publication")
    {
        format!("let mut ready = confirmed.into_direct_file_writer_remote(client, session, &crate::ObjectEncryption).ok().unwrap().into_acknowledged().ok().unwrap(); let session = ready.open_direct_primary_session(client).ok().unwrap(); let witnessed = ready.prepare_direct_remote(client, &session).ok().unwrap().with_integrity(0).ok().unwrap(); let session = &session; {probe}")
    } else if name.starts_with("direct-terminal") {
        format!("let witnessed = confirmed.into_direct_file_writer_embedded(section, &crate::ObjectEncryption).ok().unwrap().into_acknowledged().ok().unwrap().prepare_direct_embedded(section).ok().unwrap().with_integrity(0).ok().unwrap(); {probe}")
    } else if name.starts_with("drive-remote-append-") {
        format!("let ready = allocated.into_stream_file_writer_remote(client, session).ok().unwrap().into_acknowledged().ok().unwrap(); {probe}")
    } else if name.starts_with("owned-remote-append-") {
        let input = if name.starts_with("owned-remote-append-part-reserved-eof") {
            "let input = &crate::StreamPartFinalizeInput::fixture();"
        } else {
            ""
        };
        format!("let ready = allocated.into_stream_file_writer_remote(client, session).ok().unwrap().into_acknowledged().ok().unwrap(); let mut owned = ready.prepare_owned_remote_append().ok().unwrap(); {input} {probe}")
    } else if name.starts_with("append-publish-") || name.starts_with("append-apply-") {
        format!("let prepared = allocated.into_stream_file_writer_embedded(section).ok().unwrap().into_acknowledged().ok().unwrap().prepare_append_embedded(section).ok().unwrap(); let submission = prepared.into_submission(); {probe}")
    } else {
        probe.to_owned()
    }
}
