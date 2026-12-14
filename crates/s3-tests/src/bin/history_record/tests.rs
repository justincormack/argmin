// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use record::Step;
use s3_history::{Event, Outcome, Request};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpSocket, TcpStream};

pub(super) fn local_frontend(endpoint: &str) -> Frontend<'_> {
    Frontend::new(
        endpoint,
        SignedRequestCredentials {
            access_key: TEST_ACCESS_KEY,
            secret_key: TEST_SECRET_KEY,
            region: TEST_REGION,
            tls_ca_pem: None,
        },
    )
}

pub(super) async fn receive(
    listener: &TcpListener,
    method: &str,
    key: &str,
) -> (TcpStream, Vec<u8>) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
    }
    assert!(headers.starts_with(&format!("{method} /bucket/{key} HTTP/1.1")));
    let headers = headers.to_ascii_lowercase();
    assert!(headers.contains("authorization: aws4-hmac-sha256"));
    let mut body = Vec::new();
    if method == "PUT" {
        assert!(headers.contains("content-length: 80\r\n"));
        body.resize(80, 0);
        reader.read_exact(&mut body).await.unwrap();
    }
    (reader.into_inner(), body)
}

async fn reply(listener: &TcpListener, method: &str, status: &str, body: &str) {
    let (mut stream, _) = receive(listener, method, "k").await;
    let response = format!(
        "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes()).await.unwrap();
}

#[test]
fn refused_delete_cannot_explain_a_missing_object() {
    RT.block_on(async {
        let writer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first = format!("http://{}", writer.local_addr().unwrap());
        // Reserve the port without listening, so the DELETE is refused and
        // no other test can claim the port before we start serving GETs.
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let second = format!("http://{}", socket.local_addr().unwrap());
        let recorder = Recorder::new(
            vec![local_frontend(&first), local_frontend(&second)],
            "bucket",
            7,
            80,
        );
        tokio::join!(
            recorder.attempt(0, "k", Step::Put(0)),
            reply(&writer, "PUT", "200 OK\r\nETag: \"written\"", ""),
        );
        recorder.attempt(1, "k", Step::Delete).await;
        let reader = socket.listen(1).unwrap();
        tokio::join!(
            recorder.attempt(1, "k", Step::GetAbsent),
            reply(
                &reader,
                "GET",
                "404 Not Found",
                "<Error><Code>NoSuchKey</Code><Key>k</Key></Error>"
            ),
        );
        let (mut history, observations) = recorder.finish();
        assert_eq!(observations.coverage.failed_attempts, [3]);
        assert_eq!(observations.coverage.ambiguous_mutations, 0);
        assert!(matches!(
            history.events[3],
            Event::Finish {
                outcome: Outcome::Unsent {},
                ..
            }
        ));
        assert!(matches!(
            check(&history, DEFAULT_MAX_STATES).verdict,
            Verdict::Violation {
                failing_prefix: 6,
                ..
            }
        ));
        // Losing the reply after dispatch would allow the DELETE to take effect.
        history.events[3] = Event::Finish {
            id: 3,
            outcome: Outcome::Lost {},
        };
        assert!(matches!(
            check(&history, DEFAULT_MAX_STATES).verdict,
            Verdict::Legal { .. }
        ));
    });
}

#[test]
fn unexpected_errors_and_malformed_successes_do_not_count_as_progress() {
    RT.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let recorder = Recorder::new(vec![local_frontend(&endpoint)], "bucket", 7, 80);
        for (step, status, body) in [
            (
                Step::GetAbsent,
                "404 Not Found",
                "<Error><Code>NoSuchBucket</Code></Error>",
            ),
            (Step::Get, "200 OK", "missing ETag"),
            (
                Step::Get,
                "500 Internal Server Error",
                "<Error><Code>InternalError</Code></Error>",
            ),
        ] {
            tokio::join!(
                recorder.attempt(0, "k", step),
                reply(&listener, "GET", status, body)
            );
        }
        let (history, observations) = recorder.finish();
        let coverage = &observations.coverage;
        assert!(!coverage.met);
        assert_eq!(coverage.failed_attempts, [1, 3, 5]);
        assert!(coverage.expected_responses_by_frontend.is_empty());
        let dir = tempfile::tempdir().unwrap();
        assert!(!persist(
            ReportKind::Healthy,
            dir.path(),
            history,
            &observations,
            json!({})
        )
        .unwrap());
        let run: Value =
            serde_json::from_reader(File::open(dir.path().join("run.json")).unwrap()).unwrap();
        let attempts = &run["observations"]["attempts"];
        assert_eq!(
            coverage.longest_gap_ns,
            attempts[2]["end_ns"].as_u64().unwrap() - attempts[0]["start_ns"].as_u64().unwrap()
        );
        assert_eq!(run["check"]["verdict"]["result"], "inconclusive");
        assert_eq!(run["replay_matches"], true);
        assert_eq!(run["passed"], false);
        let trace: Value =
            serde_json::from_reader(File::open(dir.path().join("history.json")).unwrap()).unwrap();
        assert_eq!(trace["events"][1]["outcome"]["error"], "NoSuchBucket");
        assert_eq!(trace["events"][5]["outcome"]["status"], 500);
        assert_eq!(trace["events"][5]["outcome"]["error"], "InternalError");
    });
}

#[test]
fn dropped_put_reply_is_one_signed_attempt() {
    RT.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let recorder = Recorder::new(vec![local_frontend(&endpoint)], "bucket", 7, 80);
        let mut requests = Vec::new();
        let serve = async {
            loop {
                let (_stream, body) = receive(&listener, "PUT", "k").await;
                requests.push(body);
                // Drop the connection after receiving the complete signed PUT.
            }
        };
        tokio::select! {
            _ = recorder.attempt(0, "k", Step::Put(0)) => {},
            () = serve => unreachable!(),
        }
        let (history, observations) = recorder.finish();
        assert_eq!(requests.len(), 1);
        let [Event::Invoke {
            request: Request::Put { body },
            ..
        }, Event::Finish {
            outcome: Outcome::Lost {},
            ..
        }] = history.events.as_slice()
        else {
            panic!("unexpected events {:?}", history.events);
        };
        assert_eq!(requests[0], *body);
        assert_eq!(observations.coverage.ambiguous_mutations, 1);
        assert_eq!(observations.coverage.failed_attempts, [1]);
        assert!(matches!(
            check(&history, DEFAULT_MAX_STATES).verdict,
            Verdict::Legal { .. }
        ));
        let dir = tempfile::tempdir().unwrap();
        assert!(!persist(
            ReportKind::Healthy,
            dir.path(),
            history,
            &observations,
            json!({})
        )
        .unwrap());
        let run: Value =
            serde_json::from_reader(File::open(dir.path().join("run.json")).unwrap()).unwrap();
        assert_eq!(
            run["observations"]["attempts"][0]["issue"],
            "transport_error"
        );
        assert_eq!(run["replay_matches"], true);
    });
}

#[test]
fn local_history_replays_and_detects_corruption_and_stale_reads() {
    RT.block_on(async {
        for pair in [false, true] {
            let server = TestServer::start_http_for_history(pair).await;
            let client = s3_tests::build_client_with_ca(
                server.endpoint(),
                TEST_ACCESS_KEY,
                TEST_SECRET_KEY,
                TEST_REGION,
                None,
            );
            let bucket = "history-test";
            client.create_bucket().bucket(bucket).send().await.unwrap();
            let frontends = std::iter::once(server.endpoint())
                .chain(server.second_endpoint())
                .map(local_frontend)
                .collect();
            let recorder = Recorder::new(frontends, bucket, 7, 128);
            recorder.workload().await;
            let (history, observations) = recorder.finish();
            let summary = serde_json::to_value(&observations).unwrap();
            assert_eq!(
                observations.coverage.expected_responses_by_frontend.len(),
                if pair { 2 } else { 1 }
            );
            assert_eq!(observations.coverage.ambiguous_mutations, 0);
            assert!(observations.coverage.met, "{summary}");
            assert_eq!(observations.coverage.overlapping_pairs, 4);
            assert_eq!(
                observations.coverage.reads_after_other_frontend_put,
                if pair { 9 } else { 0 }
            );
            let dir = tempfile::tempdir().unwrap();
            assert!(persist(
                ReportKind::Healthy,
                dir.path(),
                history,
                &observations,
                json!({})
            )
            .unwrap());
            let trace = fs::read(dir.path().join("history.json")).unwrap();
            let mut history: History = serde_json::from_slice(&trace).unwrap();
            let verdict = check(&history, DEFAULT_MAX_STATES).verdict;
            assert!(matches!(verdict, Verdict::Legal { .. }), "{verdict:?}");
            assert_eq!(
                summary["attempts"].as_array().unwrap().len(),
                if pair { 33 } else { 27 }
            );
            let mut corrupted: History = serde_json::from_slice(&trace).unwrap();
            let body = corrupted
                .events
                .iter_mut()
                .find_map(|event| match event {
                    Event::Finish {
                        outcome:
                            Outcome::Http {
                                status: 200, body, ..
                            },
                        ..
                    } if !body.is_empty() => Some(body),
                    _ => None,
                })
                .unwrap();
            body[100] ^= 1;
            assert!(matches!(
                check(&corrupted, DEFAULT_MAX_STATES).verdict,
                Verdict::Violation { .. }
            ));
            for bytes in [trace, fs::read(dir.path().join("run.json")).unwrap()] {
                let serialized = String::from_utf8(bytes).unwrap();
                for forbidden in [
                    TEST_ACCESS_KEY,
                    TEST_SECRET_KEY,
                    "Authorization",
                    "Credential=",
                ] {
                    assert!(!serialized.contains(forbidden));
                }
            }
            // Replace the post-race GET with the entire older response, ETag included.
            let mut reads = history
                .events
                .iter_mut()
                .filter_map(|event| match event {
                    Event::Finish {
                        outcome: outcome @ Outcome::Http { status: 200, .. },
                        ..
                    } => Some(outcome),
                    _ => None,
                })
                .filter(
                    |outcome| matches!(outcome, Outcome::Http { body, .. } if !body.is_empty()),
                );
            let before = reads.next().unwrap();
            let after = reads.next().unwrap();
            let Outcome::Http { body, etag, .. } = before else {
                unreachable!()
            };
            let Outcome::Http {
                body: newer_body,
                etag: newer_etag,
                ..
            } = after
            else {
                unreachable!()
            };
            newer_body.clone_from(body);
            newer_etag.clone_from(etag);
            assert!(matches!(
                check(&history, DEFAULT_MAX_STATES).verdict,
                Verdict::Violation { .. }
            ));
        }
    });
}

#[test]
fn origins_cannot_include_extra_request_data() {
    for url in [
        "http://user@example.com",
        "https://example.com/?x",
        "https://example.com/#x",
        "https://example.com/path",
        "file:///",
    ] {
        assert!(origin(url).is_err());
    }
    assert_eq!(origin("http://localhost:80/").unwrap(), "http://localhost");
}
