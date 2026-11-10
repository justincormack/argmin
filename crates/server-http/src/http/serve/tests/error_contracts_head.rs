// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn real_hyper_head_success_and_error_are_intentionally_suppressed_not_missing_eof_or_cancellation(
) {
    use crate::http::contracts::testing::{observe_host, CompletionObservation};
    for existing in [false, true] {
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend(tmp.path());
        let host = format!("contract-head-{existing}");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let payload = b"HEAD must not read or deliver these bytes";
        if existing {
            put_test_object(&frontend, "contract-bucket", "key", payload);
        }
        let observer = observe_host(&host, |_| {});
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        observer.observe_completion(move |observation| {
            let _ = tx.send(observation);
        });
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        let signed = sign_headers("HEAD", "/contract-bucket/key", &addr, b"", &[]);
        let request = format!("HEAD /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256);
        let raw = send_raw_http_request(&addr, &request, b"");
        let (head, body) = raw.split_once("\r\n\r\n").unwrap();
        assert!(body.is_empty(), "HEAD delivered source bytes: {body:?}");
        let status = if existing { 200 } else { 404 };
        assert!(head.starts_with(if existing {
            "HTTP/1.1 200 OK\r\n"
        } else {
            "HTTP/1.1 404 Not Found\r\n"
        }));
        let headers: std::collections::BTreeMap<_, _> = head
            .split("\r\n")
            .skip(1)
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.to_ascii_lowercase(), value.trim().to_string())
            })
            .collect();
        assert_eq!(headers.get("server").map(String::as_str), Some("AmazonS3"));
        assert_eq!(
            headers.get("x-amz-id-2").map(String::as_str),
            Some(host.as_str())
        );
        assert!(!headers.get("x-amz-request-id").unwrap().is_empty());
        assert!(headers.get("date").unwrap().ends_with(" GMT"));
        if existing {
            assert_eq!(
                headers.get("content-length"),
                Some(&payload.len().to_string())
            );
            assert!(headers.contains_key("etag"));
            assert!(headers.contains_key("last-modified"));
        } else {
            assert_eq!(
                headers.get("content-type").map(String::as_str),
                Some("application/xml")
            );
            assert!(!headers.contains_key("etag"));
        }
        let mut body_finished = false;
        let mut body_dropped = false;
        let mut transport_finished = false;
        // Error selection already emitted its terminal error diagnostic before
        // handoff; success emits a body-finish diagnostic at suppression/drop.
        for _ in 0..if existing { 3 } else { 2 } {
            match tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .expect("completion observation watchdog")
                .expect("real body/transport terminal observation")
            {
                CompletionObservation::BodyDrop {
                    status: actual,
                    suppressed_head,
                    diagnostic_finished,
                } => {
                    assert_eq!(actual, status);
                    assert!(suppressed_head);
                    if !existing {
                        assert!(diagnostic_finished, "selected HEAD error remains its original terminal error, never a dropped-body diagnostic");
                    }
                    assert!(!body_dropped);
                    body_dropped = true;
                }
                CompletionObservation::Body {
                    status: actual,
                    outcome,
                } => {
                    assert_eq!(actual, status);
                    assert_eq!(
                        outcome, "head_suppressed",
                        "not dropped/cancelled or fabricated read EOF"
                    );
                    assert!(!body_finished);
                    body_finished = true;
                }
                CompletionObservation::Transport {
                    status: actual,
                    committed,
                    completed,
                    source_complete,
                    suppressed_head,
                } => {
                    assert_eq!(actual, status);
                    assert!(committed && completed && suppressed_head);
                    if !existing {
                        assert!(!source_complete, "HEAD suppression is distinct from verified EOF of its unpolled error document");
                    }
                    assert!(!transport_finished);
                    transport_finished = true;
                }
            }
        }
        assert_eq!(body_finished, existing);
        assert!(body_dropped && transport_finished);
    }
}
