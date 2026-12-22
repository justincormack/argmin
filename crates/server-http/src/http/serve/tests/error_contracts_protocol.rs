// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[test]
fn scoped_buffered_get_intake_never_enters_s3_router_for_sts() {
    let get = make_parts("GET", "/contract-bucket/key", &[("host", "localhost")]);
    assert!(!is_scoped_buffered_get(EndpointKind::StsOnly, &get));
    assert!(is_scoped_buffered_get(EndpointKind::S3Only, &get));
    let sts = make_parts("POST", "/", &[("host", "localhost")]);
    assert!(!is_scoped_buffered_get(EndpointKind::StsOnly, &sts));
    assert!(!is_scoped_buffered_get(EndpointKind::S3Only, &sts));
}

#[tokio::test(flavor = "multi_thread")]
async fn unrelated_non_utf8_header_does_not_preempt_authentication_or_publication() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "raw-header-bucket");
    let (addr, _server_guard) = start_test_server(frontend).await;
    let path = "/raw-header-bucket/key";
    let original = b"signed-payload";
    let replacement = b"anonymous-payload";

    let send = |method: &str, body: &[u8], signed: bool| {
        let mut head = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nx-bad: ").into_bytes();
        head.push(0xff);
        head.extend_from_slice(b"\r\n");
        if signed {
            let signature = sign_headers(method, path, &addr, body, &[]);
            head.extend_from_slice(
                format!(
                    "Authorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n",
                    signature.authorization, signature.amz_date, signature.amz_content_sha256
                )
                .as_bytes(),
            );
        }
        head.extend_from_slice(format!("Content-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes());
        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream.write_all(&head).unwrap();
        stream.write_all(body).unwrap();
        read_http_response(&mut stream, Duration::from_secs(5))
    };

    let put = send("PUT", original, true);
    assert!(put.starts_with("HTTP/1.1 200"), "{put}");
    let get = send("GET", b"", true);
    assert!(get.starts_with("HTTP/1.1 200"), "{get}");
    assert!(get.contains("signed-payload"), "{get}");

    for (method, body) in [("PUT", replacement.as_slice()), ("GET", b"".as_slice())] {
        let denied = send(method, body, false);
        assert!(denied.starts_with("HTTP/1.1 403"), "{method}: {denied}");
        assert!(denied.contains("<Code>AccessDenied</Code>"), "{method}: {denied}");
    }
    let get = send("GET", b"", true);
    assert!(get.contains("signed-payload"), "{get}");
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_content_length_is_rejected_before_request_intake() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    let (addr, _server_guard) = start_test_server(frontend).await;
    for method in ["GET", "PUT"] {
        for value in ["-1", "not-a-number"] {
            let mut stream = StdTcpStream::connect(&addr).unwrap();
            stream
                .write_all(
                    format!("{method} /bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: {value}\r\nConnection: close\r\n\r\n").as_bytes(),
                )
                .unwrap();
            let response = read_http_response(&mut stream, Duration::from_secs(5));
            assert!(response.starts_with("HTTP/1.1 400"), "{method} {value}: {response}");
            let request_id = response
                .lines()
                .find_map(|line| line.strip_prefix("x-amz-request-id: "))
                .expect("Hyper intake error should carry a request ID");
            assert_eq!(request_id.trim_end_matches('\r').len(), 16, "{response}");
            assert!(response.ends_with("\r\n\r\n"), "{response}");
        }
    }
}

#[derive(Default)]
struct ProtocolFlushState {
    bytes: Vec<u8>,
    allowed: bool,
    blocked: Option<tokio::sync::oneshot::Sender<()>>,
    waiter: Option<std::task::Waker>,
}
struct ProtocolFlushIo {
    inner: tokio::io::DuplexStream,
    state: Arc<Mutex<ProtocolFlushState>>,
}
impl tokio::io::AsyncRead for ProtocolFlushIo {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl tokio::io::AsyncWrite for ProtocolFlushIo {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bytes: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let result = std::pin::Pin::new(&mut self.inner).poll_write(cx, bytes);
        if let std::task::Poll::Ready(Ok(n)) = &result {
            self.state
                .lock()
                .unwrap()
                .bytes
                .extend_from_slice(&bytes[..*n]);
        }
        result
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let mut state = self.state.lock().unwrap();
        if !state.allowed && state.bytes.windows(8).any(|bytes| bytes == b"</Error>") {
            state.waiter = Some(cx.waker().clone());
            let blocked = state.blocked.take();
            drop(state);
            if let Some(blocked) = blocked {
                let _ = blocked.send(());
            }
            return std::task::Poll::Pending;
        }
        drop(state);
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_protocol_actual_intake_sources_survive_final_flush_or_cancellation() {
    use crate::http::contracts::testing::{self, CompletionObservation};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // All requests enter the real serve_connection -> handle -> dispatcher
    // path. No error, selected-operation receipt or mapped tuple is injected.
    for case in [
        "put-route",
        "get-body",
        "dispatcher-route",
        "put-uri",
    ] {
        for cancel in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("protocol-{case}-{cancel}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            let state = Arc::new(ServerState {
                pool: vec![frontend],
                host_id: Arc::from(host.as_str()),
                counter: AtomicUsize::new(0),
                request_semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
                _request_admission_capacity_guard: observability::request_admission_capacity_guard(
                    1,
                ),
                segment_buffer_pool: SegmentBufferPool::new(1),
                config: ServeConfig::default(),
                endpoint_kind: EndpointKind::S3Only,
            });
            let (tx, rx) = std::sync::mpsc::channel();
            let observer = testing::observe_host(&host, move |event| {
                let _ = tx.send(event);
            });
            let released = observer.next_mapped_release();
            let (drop_tx, drop_rx) = tokio::sync::oneshot::channel();
            let drop_tx = Mutex::new(Some(drop_tx));
            observer.observe_completion(move |event| {
                if let CompletionObservation::BodyDrop { .. } = event {
                    let tx = drop_tx.lock().unwrap().take();
                    if let Some(tx) = tx {
                        let _ = tx.send(());
                    }
                }
            });
            let (blocked_tx, blocked_rx) = tokio::sync::oneshot::channel();
            let gate = Arc::new(Mutex::new(ProtocolFlushState {
                blocked: Some(blocked_tx),
                ..ProtocolFlushState::default()
            }));
            let (mut client, server) = tokio::io::duplex(4 * 1024 * 1024);
            let io = TokioIo::new(ProtocolFlushIo {
                inner: server,
                state: Arc::clone(&gate),
            });
            let owner = Arc::clone(&state);
            let mut connection = tokio::spawn(async move {
                serve_connection(
                    owner,
                    io,
                    Duration::from_secs(30),
                    TransportSecurity::InsecureHttp,
                    None,
                    None,
                )
                .await
            });
            let mut raw = match case {
                "put-route" => format!("PUT /contract-bucket/{} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 256\r\n\r\n", "x".repeat(1025)).into_bytes(),
                "get-body" => {
                    let mut raw = format!("GET /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n", MAX_BUFFERED_CONTROL_BODY_SIZE + 256).into_bytes();
                    raw.resize(raw.len() + MAX_BUFFERED_CONTROL_BODY_SIZE + 1, b'x'); raw
                },
                "dispatcher-route" => b"POST /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                "put-uri" => b"PUT /contract-bucket/bad%80key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                _ => unreachable!(),
            };
            // Leave PUT and oversized GET bodies incomplete, with additional
            // HTTP-looking bytes that must never become a second request.
            if matches!(case, "put-route" | "get-body") {
                raw.extend_from_slice(
                    b"GET /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\n\r\n",
                );
            }
            client.write_all(&raw).await.unwrap();
            tokio::select! { result = blocked_rx => result.unwrap(), result = &mut connection => panic!("connection ended before gated final flush: {result:?}") }
            drop_rx
                .await
                .expect("actual Hyper response body dropped before flush");
            let event = rx.try_recv().expect("checked protocol mapping");
            assert!(rx.try_recv().is_err());
            assert_eq!(event.profile, "Protocol");
            assert_eq!(event.channel, "OrdinaryXml");
            assert!(!event.evaluation_matches);
            let (stage, identity, status) = match case {
                "put-route" => ("Routing", "Xml(ProtocolKeyTooLong)", 400),
                "get-body" => ("RequestBody", "BodyCollection(TooLarge)", 400),
                "dispatcher-route" => ("Routing", "Xml(ProtocolMethodNotAllowed)", 405),
                "put-uri" => ("Routing", "Xml(ProtocolInvalidUri)", 400),
                _ => unreachable!(),
            };
            assert_eq!(event.stage, stage);
            assert_eq!(event.identity, identity);
            assert_eq!(event.wire_status, status);
            assert!(event.source.upgrade().is_some());
            assert_eq!(state.request_semaphore.available_permits(), 0);
            let wire = String::from_utf8(gate.lock().unwrap().bytes.clone()).unwrap();
            assert_eq!(wire.matches("HTTP/1.1 ").count(), 1);
            let response = ContractWireResponse::from_wire(&wire);
            assert_eq!(response.status, status);
            let request_id = response.assert_xml_headers(&host, None);
            let expected = match case {
                "put-route" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>KeyTooLongError</Code><Message>Your key is too long</Message><Size>1025</Size><MaxSizeAllowed>1024</MaxSizeAllowed><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-body" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>MaxMessageLengthExceeded</Code><Message>Your request was too big.</Message><MaxMessageLengthBytes>2621440</MaxMessageLengthBytes><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "dispatcher-route" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>MethodNotAllowed</Code><Message>method not allowed</Message><Resource>/contract-bucket/key</Resource><RequestId>{request_id}</RequestId></Error>"),
                "put-uri" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidURI</Code><Message>Couldn't parse the specified URI.</Message><Resource>/contract-bucket/bad%80key</Resource><RequestId>{request_id}</RequestId></Error>"),
                _ => unreachable!(),
            };
            assert_eq!(response.body, expected);
            assert_eq!(
                response.headers.get("connection").map(String::as_str),
                Some("close")
            );
            if cancel {
                connection.abort();
                assert!(connection.await.unwrap_err().is_cancelled());
            } else {
                let wake = {
                    let mut gate = gate.lock().unwrap();
                    gate.allowed = true;
                    gate.waiter.take()
                };
                wake.unwrap().wake();
                client.shutdown().await.unwrap();
                let mut delivered = Vec::new();
                client.read_to_end(&mut delivered).await.unwrap();
                connection.await.unwrap();
                assert_eq!(
                    String::from_utf8(delivered)
                        .unwrap()
                        .matches("HTTP/1.1 ")
                        .count(),
                    1
                );
            }
            released.await.unwrap();
            assert!(event.source.upgrade().is_none());
            assert_eq!(state.request_semaphore.available_permits(), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_buffered_get_body_collection_failures_keep_owned_identities() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for (case, half_close, idle_timeout, absolute_timeout, identity, message) in [
        (
            "read-failed",
            true,
            Duration::from_secs(2),
            Duration::from_secs(3),
            "BodyCollection(ReadFailed)",
            "failed to read request body",
        ),
        (
            "idle-timeout",
            false,
            Duration::from_millis(100),
            Duration::from_secs(2),
            "BodyCollection(IdleTimeout)",
            "request body read timed out",
        ),
        (
            "auth-deadline",
            false,
            Duration::from_secs(2),
            Duration::from_millis(100),
            "BodyCollection(AuthenticationDeadline)",
            "request body authentication deadline expired",
        ),
    ] {
        let host_id = format!("contract-body-collection-{case}");
        let tmp = test_util::tempdir();
        let mut frontend = setup_frontend(tmp.path());
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host_id.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let (tx, rx) = std::sync::mpsc::channel();
        let _observer = crate::http::contracts::testing::observe_host(&host_id, move |event| {
            let _ = tx.send(event);
        });
        let config = ServeConfig {
            body_idle_timeout: idle_timeout,
            pre_auth_body_timeout: absolute_timeout,
            ..ServeConfig::default()
        };
        let (addr, _server) = start_test_server_with_config(frontend, config, 1).await;
        let mut client = tokio::net::TcpStream::connect(&addr).await.unwrap();
        let request = format!(
            "GET /contract-bucket/key HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 100\r\nConnection: close\r\n\r\n"
        );
        client.write_all(request.as_bytes()).await.unwrap();
        if half_close {
            client.shutdown().await.unwrap();
        }
        let mut wire = Vec::new();
        tokio::time::timeout(Duration::from_secs(4), client.read_to_end(&mut wire))
            .await
            .expect("buffered GET body rejection response")
            .unwrap();
        let response = ContractWireResponse::from_wire(std::str::from_utf8(&wire).unwrap());
        assert_eq!(response.status, 400, "{case}");
        let request_id = response.assert_xml_headers(&host_id, None);
        assert_eq!(
            response.body,
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidRequest</Code><Message>{message}</Message><Resource></Resource><RequestId>{request_id}</RequestId></Error>"
            ),
            "{case}"
        );
        let event = rx.try_recv().expect("body collection mapping");
        assert_eq!(event.profile, "Protocol", "{case}");
        assert_eq!(event.stage, "RequestBody", "{case}");
        assert_eq!(event.identity, identity, "{case}");
        assert_eq!(event.channel, "OrdinaryXml", "{case}");
    }
}
