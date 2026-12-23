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
        "get-uri",
        "get-short-bucket",
        "put-short-bucket",
        "get-underscore-bucket",
        "get-quoted-bucket",
        "get-control-bucket",
        "get-key-utf8-before-bucket",
        "unknown-method",
        "key-observation-worker",
    ] {
        for cancel in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("protocol-{case}-{cancel}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            if matches!(case, "put-route" | "key-observation-worker") {
                create_test_bucket(&frontend, "contract-bucket");
            }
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
            if case == "key-observation-worker" {
                observer.panic_next_request_worker(
                    testing::RequestWorkerPoint::RoutingBucketObservation,
                    Box::new("bucket observation worker panic"),
                );
            }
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
                "put-uri" => b"PUT /contract-bucket/bad%80key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n".to_vec(),
                "get-uri" => b"GET /contract-bucket/bad%80key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "get-short-bucket" => b"GET /ab/key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "put-short-bucket" => b"PUT /ab/key HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n".to_vec(),
                "get-underscore-bucket" => b"GET /contract_bucket/key HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_vec(),
                "get-quoted-bucket" => b"GET /abc%22def/key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "get-control-bucket" => b"GET /abc%1Fdef/key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "get-key-utf8-before-bucket" => b"GET /ab/bad%80key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "unknown-method" => b"FOO /contract-bucket/key HTTP/1.1\r\nHost: localhost\r\n\r\n".to_vec(),
                "key-observation-worker" => format!("PUT /contract-bucket/{} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", "x".repeat(1025)).into_bytes(),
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
                "put-route" => ("Routing", "Routing(KeyTooLong)", 400),
                "get-body" => ("RequestBody", "BodyCollection(TooLarge)", 400),
                "dispatcher-route" => ("Routing", "Routing(ObjectMethodNotAllowed)", 405),
                "put-uri" | "get-uri" | "get-key-utf8-before-bucket" => ("Routing", "Routing(InvalidUri)", 400),
                "get-short-bucket" | "put-short-bucket" | "get-quoted-bucket" | "get-control-bucket" => {
                    ("Routing", "Routing(InvalidBucket)", 400)
                }
                "get-underscore-bucket" => ("Routing", "Routing(MissingBucket)", 404),
                "unknown-method" => ("Routing", "Routing(BadMethod)", 400),
                "key-observation-worker" => ("Worker", "Xml(Internal)", 500),
                _ => unreachable!(),
            };
            assert_eq!(event.stage, stage);
            assert_eq!(event.identity, identity);
            assert_eq!(event.wire_status, status);
            assert!(event.source.upgrade().is_some());
            if case == "key-observation-worker" {
                assert!(event.request_worker.as_ref().unwrap().upgrade().unwrap().is_panic());
            }
            assert_eq!(state.request_semaphore.available_permits(), 0);
            let wire = String::from_utf8(gate.lock().unwrap().bytes.clone()).unwrap();
            assert_eq!(wire.matches("HTTP/1.1 ").count(), 1);
            let response = ContractWireResponse::from_wire(&wire);
            assert_eq!(response.status, status);
            let request_id = if case == "dispatcher-route" {
                assert_eq!(response.headers.get("content-type").map(String::as_str), Some("application/xml"));
                assert_eq!(response.headers.get("server").map(String::as_str), Some("AmazonS3"));
                assert_eq!(response.headers.get("x-amz-id-2").map(String::as_str), Some(host.as_str()));
                assert_eq!(response.headers.get("x-amz-bucket-region"), None);
                response.headers.get("x-amz-request-id").unwrap().as_str()
            } else {
                response.assert_xml_headers(&host, None)
            };
            let expected = match case {
                "put-route" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>KeyTooLongError</Code><Message>Your key is too long</Message><Size>1025</Size><MaxSizeAllowed>1024</MaxSizeAllowed><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-body" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>MaxMessageLengthExceeded</Code><Message>Your request was too big.</Message><MaxMessageLengthBytes>2621440</MaxMessageLengthBytes><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "dispatcher-route" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>MethodNotAllowed</Code><Message>The specified method is not allowed against this resource.</Message><Method>POST</Method><ResourceType>OBJECT</ResourceType><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "put-uri" | "get-uri" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidURI</Code><Message>Couldn't parse the specified URI.</Message><URI>/contract-bucket/bad%80key</URI><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-key-utf8-before-bucket" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidURI</Code><Message>Couldn't parse the specified URI.</Message><URI>/ab/bad%80key</URI><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-short-bucket" | "put-short-bucket" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidBucketName</Code><Message>The specified bucket is not valid.</Message><BucketName>ab</BucketName><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-quoted-bucket" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidBucketName</Code><Message>The specified bucket is not valid.</Message><BucketName>abc\"def</BucketName><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-control-bucket" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidBucketName</Code><Message>The specified bucket is not valid.</Message><BucketName>abc&#31;def</BucketName><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "get-underscore-bucket" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message><BucketName>contract_bucket</BucketName><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "unknown-method" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>BadRequest</Code><Message>An error occurred when parsing the HTTP request.</Message><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"),
                "key-observation-worker" => format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>/contract-bucket/{}</Resource><RequestId>{request_id}</RequestId></Error>", "x".repeat(1025)),
                _ => unreachable!(),
            };
            assert_eq!(response.body, expected);
            if case == "dispatcher-route" {
                assert_eq!(
                    response.headers.get("allow").map(String::as_str),
                    Some("HEAD, DELETE, GET, PUT")
                );
            }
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
            if case == "key-observation-worker" {
                assert!(event.request_worker.as_ref().unwrap().upgrade().is_none());
            }
            assert_eq!(state.request_semaphore.available_permits(), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn nul_object_keys_receive_empty_routing_rejection_and_close_connection() {
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    let host = "empty-routing-protocol";
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host);
    let (tx, rx) = std::sync::mpsc::channel();
    let _observer = crate::http::contracts::testing::observe_host(host, move |event| {
        let _ = tx.send(event);
    });
    let (addr, _server_guard) = start_test_server(frontend).await;
    for method in ["GET", "PUT"] {
        for target in ["/bucket/bad%00key", "/buck%00et/key", "/ab/bad%80%00key"] {
            let mut stream = StdTcpStream::connect(&addr).unwrap();
            stream
                .write_all(
                    format!("{method} {target} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\n\r\n")
                        .as_bytes(),
                )
                .unwrap();
            let wire = read_http_response(&mut stream, Duration::from_secs(5));
            let response = ContractWireResponse::from_wire(&wire);
            assert_eq!(response.status, 400, "{method} {target}: {wire}");
            assert!(response.body.is_empty(), "{method} {target}: {wire}");
            assert_eq!(response.headers.get("content-length").map(String::as_str), Some("0"));
            assert_eq!(response.headers.get("connection").map(String::as_str), Some("close"));
            assert!(response.headers.contains_key("x-amz-request-id"));
            assert_eq!(response.headers.get("x-amz-id-2").map(String::as_str), Some(host));
            let event = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(event.identity, "Routing(NullTarget)");
            assert_eq!(event.channel, "EmptyRouting");
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut byte = [0];
            assert_eq!(stream.read(&mut byte).unwrap(), 0, "{method} {target}: connection not closed");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_put_targets_precede_large_body_collection() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    let (addr, _server_guard) = start_test_server(frontend).await;
    for (target, code) in [
        ("/bucket/bad%00key", None),
        ("/bucket/bad%80key", Some("InvalidURI")),
        ("/ab/key", Some("InvalidBucketName")),
    ] {
        let mut stream = StdTcpStream::connect(&addr).unwrap();
        let body = vec![b'x'; 3 * 1024 * 1024];
        stream.write_all(format!("PUT {target} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes()).unwrap();
        let mut writer = stream.try_clone().unwrap();
        writer.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        let send = std::thread::spawn(move || {
            // Early rejection can close the connection while the body is in flight.
            let _ = writer.write_all(&body);
        });
        let wire = read_http_response(&mut stream, Duration::from_secs(5));
        send.join().unwrap();
        let response = ContractWireResponse::from_wire(&wire);
        assert_eq!(response.status, 400, "{target}: {wire}");
        match code {
            Some(code) => assert!(response.body.contains(&format!("<Code>{code}</Code>")), "{target}: {wire}"),
            None => assert!(response.body.is_empty(), "{target}: {wire}"),
        }
        assert!(!response.body.contains("MaxMessageLengthExceeded"), "{target}: {wire}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn oversized_key_uses_one_bucket_observation_for_error_and_cors() {
    fn read_head(stream: &mut StdTcpStream) -> String {
        let mut bytes = Vec::new();
        let mut byte = [0];
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        while !bytes.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            bytes.push(byte[0]);
        }
        String::from_utf8(bytes).unwrap()
    }

    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "route-exists-bucket");
    frontend.coordinator.put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
        bucket: bucket_request("route-exists-bucket"),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod><AllowedMethod>HEAD</AllowedMethod></CORSRule></CORSConfiguration>",
    }).unwrap();
    let (addr, _server_guard) = start_test_server(Arc::clone(&frontend)).await;
    let long_key = "x".repeat(1025);
    for method in ["GET", "PUT", "HEAD"] {
        for origin in [None, Some("https://example.com")] {
            for (bucket, status, code) in [
                ("route-exists-bucket", 400, "KeyTooLongError"),
                ("route-absent-bucket", 404, "NoSuchBucket"),
            ] {
                let mut stream = StdTcpStream::connect(&addr).unwrap();
                let origin_header = origin.map_or(String::new(), |value| format!("Origin: {value}\r\n"));
                let request = format!("{method} /{bucket}/{long_key} HTTP/1.1\r\nHost: {addr}\r\n{origin_header}Content-Length: 0\r\n\r\n");
                stream.write_all(request.as_bytes()).unwrap();
                let wire = if method == "HEAD" { read_head(&mut stream) } else { read_http_response(&mut stream, Duration::from_secs(5)) };
                let response = if method == "HEAD" {
                    ContractWireResponse::from_head_wire(&wire)
                } else {
                    ContractWireResponse::from_wire(&wire)
                };
                assert_eq!(response.status, status, "{method} {bucket} {origin:?}: {wire}");
                if method == "HEAD" {
                    assert!(response.body.is_empty(), "{method} {bucket}: {wire}");
                } else {
                    assert!(response.body.contains(&format!("<Code>{code}</Code>")), "{method} {bucket}: {wire}");
                }
                let cors = if status == 400 { origin } else { None };
                assert_eq!(response.headers.get("access-control-allow-origin").map(String::as_str), cors, "{method} {bucket}: {wire}");
                if status == 400 {
                    assert_eq!(response.headers.get("connection").map(String::as_str), Some("close"), "{method} {bucket}: {wire}");
                    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                    let mut byte = [0];
                    assert_eq!(stream.read(&mut byte).unwrap(), 0, "{method} {bucket}: connection not closed");
                } else {
                    assert_ne!(response.headers.get("connection").map(String::as_str), Some("close"), "{method} {bucket}: {wire}");
                    stream.write_all(request.as_bytes()).unwrap();
                    let second = if method == "HEAD" { read_head(&mut stream) } else { read_http_response(&mut stream, Duration::from_secs(5)) };
                    let second = if method == "HEAD" {
                        ContractWireResponse::from_head_wire(&second)
                    } else {
                        ContractWireResponse::from_wire(&second)
                    };
                    assert_eq!(second.status, 404, "{method} {bucket}: connection was not reusable");
                }
            }
        }
    }
    assert_eq!(frontend.test_actual_cors_metadata_lookup_count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn leading_slashes_select_the_bucket_without_changing_key_slashes() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "route-slash-bucket");
    let (addr, _server_guard) = start_test_server(frontend).await;
    let send = |method: &str, path: &str, body: &[u8]| {
        let signed = sign_headers(method, path, &addr, body, &[]);
        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len()).as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        ContractWireResponse::from_wire(&read_http_response(&mut stream, Duration::from_secs(5)))
    };
    let put = send("PUT", "/route-slash-bucket/key", b"slash-payload");
    assert_eq!(put.status, 200, "{}", put.body);
    let double = send("GET", "//route-slash-bucket/key", b"");
    assert_eq!(double.status, 200, "{}", double.body);
    assert_eq!(double.body, "slash-payload");
    let key_slash = send("GET", "/route-slash-bucket//key", b"");
    assert_eq!(key_slash.status, 404, "{}", key_slash.body);
    assert!(key_slash.body.contains("<Code>NoSuchKey</Code>"), "{}", key_slash.body);
    let triple = send("GET", "///route-slash-bucket/key", b"");
    assert_eq!(triple.status, 400, "{}", triple.body);
    assert!(triple.body.contains("<BucketName></BucketName>"), "{}", triple.body);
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
