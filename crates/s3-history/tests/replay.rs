// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use std::process::Command;

use s3_history::{check, Event, History, Outcome, Request, Verdict, DEFAULT_MAX_STATES};
use serde_json::{json, Value};

fn run(events: Vec<Value>) -> Verdict {
    let history: History = serde_json::from_value(json!({
        "format":"s3-unversioned-empty-v2", "events":events
    }))
    .unwrap();
    check(&history, DEFAULT_MAX_STATES).verdict
}

fn invoke(id: u64, method: &str) -> Value {
    let mut request = json!({"method":method});
    if method == "PUT" {
        request["body"] = json!("/w==");
    }
    json!({"event":"invoke", "id":id, "logical":id, "frontend":"west",
        "bucket":"example", "key":"k", "request":request})
}

fn finish(id: u64, outcome: Value) -> Value {
    json!({"event":"finish", "id":id, "outcome":outcome})
}

fn put_ok(id: u64) -> Value {
    finish(id, json!({"kind":"http","status":200,"body":"","etag":"x"}))
}

fn head_ok(id: u64, tag: &str) -> Value {
    finish(
        id,
        json!({"kind":"http","status":200,"body":"","etag":tag,"length":1}),
    )
}

fn lost(id: u64) -> Value {
    finish(id, json!({"kind":"lost"}))
}

#[test]
fn corpus_replays_offline_with_expected_exit_codes() {
    let mut count = 0;
    for file in std::fs::read_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures")).unwrap() {
        let path = file.unwrap().path();
        let name = path.file_stem().unwrap().to_str().unwrap();
        let expected = name.split_once('-').unwrap().0;
        let code = match expected {
            "legal" => 0,
            "violation" => 1,
            "inconclusive" => 2,
            _ => panic!("unknown fixture {name}"),
        };
        let output = Command::new(env!("CARGO_BIN_EXE_s3-history"))
            .arg(&path)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(code), "{name}: {output:?}");
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        let verdict = &report["verdict"];
        assert_eq!(verdict["result"], expected, "{name}: {report}");
        match name {
            "legal-overlap" => assert_eq!(verdict["witnesses"][0]["order"], json!([2, 1, 3, 4])),
            "legal-late-put" => assert_eq!(verdict["witnesses"][0]["order"], json!([1, 3, 2, 4])),
            "violation-reversal" => {
                assert_eq!(verdict["failing_prefix"], 8);
                assert_eq!(verdict["blocked"]["attempt"], 4);
                assert_eq!(verdict["blocked"]["last_put"], 2);
            }
            "violation-wrong-key" => assert_eq!(verdict["blocked"]["mismatch"], "bytes differ"),
            _ => {}
        }
        count += 1;
    }
    assert!(count >= 9);
}

#[test]
fn failing_prefix_is_local_to_the_first_violating_key_in_lexical_order() {
    let mut earlier = invoke(1, "HEAD");
    earlier["key"] = json!("z");
    let result = run(vec![
        earlier,
        head_ok(1, "x"),
        invoke(2, "HEAD"),
        head_ok(2, "x"),
    ]);
    assert!(matches!(result, Verdict::Violation { key, failing_prefix: 4, .. } if key=="k"));
}

#[test]
fn binary_payloads_round_trip_as_base64_in_both_directions() {
    let bytes: Vec<u8> = (0..=255).cycle().take(65537).collect();
    let request = Request::Put {
        body: bytes.clone(),
    };
    let outcome = Outcome::Http {
        status: 200,
        body: bytes.clone(),
        etag: Some("x".into()),
        length: Some(bytes.len() as u64),
        error: None,
    };
    let mut put = invoke(1, "PUT");
    put["request"] = serde_json::to_value(&request).unwrap();
    let get = finish(2, serde_json::to_value(outcome).unwrap());
    for encoded in [&put["request"]["body"], &get["outcome"]["body"]] {
        assert_eq!(encoded.as_str().unwrap().len(), 4 * bytes.len().div_ceil(3));
    }
    let wire = serde_json::to_vec(&json!({
        "format":"s3-unversioned-empty-v2",
        "events":[put, put_ok(1), invoke(2, "GET"), get],
    }))
    .unwrap();
    let history: History = serde_json::from_reader(wire.as_slice()).unwrap();
    let Event::Invoke {
        request: decoded, ..
    } = &history.events[0]
    else {
        unreachable!()
    };
    assert_eq!(decoded, &request);
    assert!(matches!(
        check(&history, DEFAULT_MAX_STATES).verdict,
        Verdict::Legal { .. }
    ));
}

#[test]
fn reject_noncanonical_or_legacy_bodies() {
    for invalid in [json!("AA"), json!("_w=="), json!("/x=="), json!([255])] {
        let mut put = invoke(1, "PUT");
        put["request"]["body"] = invalid.clone();
        assert!(serde_json::from_value::<Event>(put).is_err());
        let mut response = head_ok(2, "x");
        response["outcome"]["body"] = invalid;
        assert!(serde_json::from_value::<Event>(response).is_err());
    }
    assert!(serde_json::from_value::<History>(json!({
        "format":"s3-unversioned-empty-v1", "events":[]
    }))
    .is_err());
}

#[test]
fn unknown_etag_is_bound_by_first_observation() {
    let result = run(vec![
        invoke(1, "PUT"),
        lost(1),
        invoke(2, "HEAD"),
        head_ok(2, "first"),
        invoke(3, "HEAD"),
        head_ok(3, "different"),
    ]);
    assert!(matches!(
        result,
        Verdict::Violation {
            failing_prefix: 6,
            ..
        }
    ));
}

#[test]
fn failing_prefix_does_not_use_the_future_put_reply() {
    // After event 3 the pending PUT can explain the HEAD. Only its actual
    // ETag at event 6 makes this impossible.
    let result = run(vec![
        invoke(1, "PUT"),
        invoke(2, "HEAD"),
        head_ok(2, "other"),
        invoke(3, "HEAD"),
        head_ok(3, "other"),
        put_ok(1),
        invoke(4, "HEAD"),
        head_ok(4, "x"),
    ]);
    assert!(matches!(
        result,
        Verdict::Violation {
            failing_prefix: 6,
            ..
        }
    ));
}

#[test]
fn lost_put_can_be_omitted_and_cannot_explain_an_earlier_read() {
    let absent = finish(2, json!({"kind":"http","status":404,"body":""}));
    let Verdict::Legal { witnesses } =
        run(vec![invoke(1, "PUT"), lost(1), invoke(2, "HEAD"), absent])
    else {
        panic!("unexpected violation");
    };
    assert_eq!(witnesses[0].omitted, [1]);
    assert!(matches!(
        run(vec![
            invoke(2, "HEAD"),
            head_ok(2, "x"),
            invoke(1, "PUT"),
            lost(1)
        ]),
        Verdict::Violation {
            failing_prefix: 2,
            ..
        }
    ));
}

#[test]
fn retries_remain_distinct_even_when_both_effects_are_required() {
    let mut retry = invoke(4, "PUT");
    retry["logical"] = json!(1);
    retry["frontend"] = json!("east");
    let result = run(vec![
        invoke(1, "PUT"),
        lost(1),
        invoke(2, "HEAD"),
        head_ok(2, "x"),
        invoke(3, "DELETE"),
        finish(3, json!({"kind":"http","status":204,"body":""})),
        retry,
        put_ok(4),
        invoke(5, "HEAD"),
        head_ok(5, "x"),
    ]);
    let Verdict::Legal { witnesses } = result else {
        panic!("{result:?}")
    };
    assert_eq!(witnesses[0].order, [1, 2, 3, 4, 5]);
}

#[test]
fn bucket_is_part_of_the_identity() {
    let mut read = invoke(2, "HEAD");
    read["bucket"] = json!("other");
    assert!(
        matches!(run(vec![invoke(1,"PUT"),put_ok(1),read,head_ok(2,"x")]),
        Verdict::Violation { bucket, .. } if bucket=="other")
    );
}

#[test]
fn avoid_speculating_about_unneeded_lost_writes() {
    let mut events = Vec::new();
    for i in 0..63 {
        events.extend([invoke(i, "PUT"), lost(i)]);
    }
    events.extend([
        invoke(63, "HEAD"),
        finish(63, json!({"kind":"http","status":404,"body":""})),
    ]);
    let Verdict::Legal { witnesses } = run(events) else {
        panic!("expected omission")
    };
    assert_eq!(witnesses[0].omitted.len(), 63);
    assert_eq!(witnesses[0].order, [63]);
}

#[test]
fn lost_delete_can_apply_after_a_later_write() {
    let result = run(vec![
        invoke(1, "DELETE"),
        lost(1),
        invoke(2, "PUT"),
        put_ok(2),
        invoke(3, "HEAD"),
        head_ok(3, "x"),
        invoke(4, "HEAD"),
        finish(4, json!({"kind":"http","status":404,"body":""})),
    ]);
    let Verdict::Legal { witnesses } = result else {
        panic!("{result:?}")
    };
    assert_eq!(witnesses[0].order, [2, 3, 1, 4]);
}

#[test]
fn zero_length_object_is_present() {
    let mut put = invoke(1, "PUT");
    put["request"]["body"] = json!("");
    let empty = json!({"kind":"http","status":200,"body":"","etag":"x","length":0});
    assert!(matches!(
        run(vec![put, put_ok(1), invoke(2, "GET"), finish(2, empty)]),
        Verdict::Legal { .. }
    ));
}

#[test]
fn incomplete_or_unsupported_responses_never_pass() {
    for outcome in [
        json!({"kind":"http","status":404,"body":"","error":"NoSuchBucket"}),
        json!({"kind":"http","status":503,"body":"","error":"SlowDown"}),
        json!({"kind":"http","status":200,"body":"","length":1,"etag":"x"}),
        json!({"kind":"http","status":200,"body":"","length":0}),
        json!({"kind":"truncated"}),
        json!({"kind":"invalid_response"}),
        json!({"kind":"lost"}),
    ] {
        assert!(matches!(
            run(vec![invoke(1, "GET"), finish(1, outcome)]),
            Verdict::Inconclusive { .. }
        ));
    }
    assert!(matches!(
        run(vec![invoke(1, "DELETE"), put_ok(1)]),
        Verdict::Inconclusive { .. }
    ));
    assert!(matches!(
        run(vec![invoke(1, "PUT"), head_ok(1, "x")]),
        Verdict::Inconclusive { .. }
    ));
    assert!(matches!(
        run(vec![
            invoke(1, "HEAD"),
            finish(
                1,
                json!({"kind":"http","status":404,"error":"NoSuchKey","body":""})
            )
        ]),
        Verdict::Inconclusive { .. }
    ));
}

#[test]
fn malformed_histories_do_not_reach_search() {
    let mut changed = invoke(2, "PUT");
    changed["logical"] = json!(1);
    changed["request"]["body"] = json!("/g==");
    for events in [
        vec![],
        vec![invoke(1, "PUT")],
        vec![put_ok(1)],
        vec![invoke(1, "PUT"), put_ok(1), put_ok(1)],
        vec![invoke(1, "PUT"), put_ok(1), invoke(1, "PUT"), put_ok(1)],
        vec![invoke(1, "PUT"), lost(1), changed, put_ok(2)],
    ] {
        assert!(matches!(run(events), Verdict::Inconclusive { .. }));
    }
    for bad in [
        json!({"format":"future","events":[]}),
        json!({"format":"s3-unversioned-empty-v2","events":[],"versioned":true}),
        json!({"format":"s3-unversioned-empty-v2","events":[{"event":"future"}]}),
    ] {
        assert!(serde_json::from_value::<History>(bad).is_err());
    }
    let mut conditional = invoke(1, "GET");
    conditional["request"]["if_match"] = json!("x");
    assert!(serde_json::from_value::<s3_history::Event>(conditional).is_err());
}

#[test]
fn bounds_are_inclusive_and_exhaustion_is_inconclusive() {
    let mut events = Vec::new();
    for i in 0..64 {
        events.extend([invoke(i, "PUT"), put_ok(i)]);
    }
    assert!(matches!(run(events.clone()), Verdict::Legal { .. }));
    events.extend([invoke(64, "PUT"), put_ok(64)]);
    assert!(matches!(run(events), Verdict::Inconclusive { .. }));

    let history: History =
        serde_json::from_str(include_str!("../fixtures/legal-overlap.json")).unwrap();
    let exact = check(&history, DEFAULT_MAX_STATES).states;
    assert!(matches!(
        check(&history, exact).verdict,
        Verdict::Legal { .. }
    ));
    assert!(matches!(
        check(&history, exact - 1).verdict,
        Verdict::Inconclusive { .. }
    ));
}
