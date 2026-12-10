// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{Shutdown, TcpListener, TcpStream as StdTcpStream};
    use std::panic::{self, AssertUnwindSafe};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use auth::canonical::{
        canonical_headers, canonical_query_string, canonical_request, sha256_hex, string_to_sign,
    };
    use auth::sigv4::derive_signing_key;
    use hyper_util::rt::TokioIo;
    use ring::hmac;
    use server_core::sse::{ManagedWrappingKeyConfig, StaticManagedKeyProvider};
    use storage::test_support::StorageClusterObjectTestSupport as _;
    use storage::{StorageCluster, StorageClusterRouteHandle, StorageClusterRuntimeMapHandle};

    use crate::metadata_blob::MetadataBlob;

    const TEST_ACCESS_KEY: &str = "AKID";
    const TEST_SECRET_KEY: &str = "test-secret";
    const TEST_SSE_S3_WRAPPING_KEY_B64: &str = "YWJjZGVmMDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODk=";

    fn test_storage_route_handle(initial: Arc<StorageCluster>) -> StorageClusterRouteHandle {
        match StorageClusterRuntimeMapHandle::new(Arc::clone(&initial)) {
            Ok(runtime) => runtime.route_handle(),
            Err(storage::StorageClusterRuntimeMapRefreshError::StaticRouteAuthorityRefresh) => {
                StorageClusterRouteHandle::from_static_cluster(initial).unwrap()
            }
            Err(error) => panic!("invalid test storage cluster route authority: {error}"),
        }
    }

    fn test_dynamic_storage_route_handles(
        initial: Arc<StorageCluster>,
    ) -> (StorageClusterRuntimeMapHandle, StorageClusterRouteHandle) {
        let runtime = StorageClusterRuntimeMapHandle::new(initial).unwrap();
        let route = runtime.route_handle();
        (runtime, route)
    }

    fn long_lived_test_route_map_validity() -> storage::RouteMapValidity {
        storage::RouteMapValidity::until_ms(
            storage::clock::current_time_millis().saturating_add(3_600_000),
        )
        .unwrap()
    }

    fn open_dynamic_test_storage_cluster(dir: &std::path::Path) -> Arc<StorageCluster> {
        storage::test_support::open_default_test_storage_cluster(dir)
            .test_clone_with_dynamic_route_map_validity(long_lived_test_route_map_validity())
            .expect("build dynamic test storage cluster")
    }

    struct ServerGuard(tokio::task::JoinHandle<()>);

    impl Drop for ServerGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    #[test]
    fn internal_error_response_is_500_internal_error() {
        let resp = internal_error_response(&WireResponseIds::new("request-id", "host-id"));

        assert_eq!(resp.status_code, 500);
        let body = String::from_utf8(resp.into_test_body_bytes().unwrap()).unwrap();
        assert!(body.contains("<Code>InternalError</Code>"));
        assert!(
            body.contains("<Message>We encountered an internal error. Please try again.</Message>")
        );
    }

    #[test]
    fn segment_buffer_pool_recovers_from_poisoned_lock() {
        static PANIC_HOOK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _panic_hook_guard = PANIC_HOOK_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let previous_hook = panic::take_hook();
        panic::set_hook(Box::new(|_| {}));

        let pool = SegmentBufferPool::new(4);
        let poison_result = panic::catch_unwind(AssertUnwindSafe(|| {
            let _guard = pool.cached.lock().unwrap();
            panic!("poison segment buffer pool");
        }));
        panic::set_hook(previous_hook);
        assert!(poison_result.is_err());

        let mut buf = pool.checkout();
        buf.extend_from_slice(b"data");
        pool.recycle(buf);

        let recycled = pool.checkout();
        assert!(recycled.capacity() >= crate::coordinator::INTERNAL_SEGMENT_SIZE);
        assert!(recycled.is_empty());
    }

    #[test]
    fn buffered_body_limits_use_operation_specific_caps() {
        let parts = make_parts("PUT", "/bucket?encryption", &[]);
        assert_eq!(
            buffered_body_limit_for_request_parts(EndpointKind::S3Only, &parts),
            MAX_BUCKET_ENCRYPTION_CONFIGURATION_BYTES
        );

        let parts = make_parts("POST", "/bucket/key?uploadId=upload-id", &[]);
        assert_eq!(
            buffered_body_limit_for_request_parts(EndpointKind::S3Only, &parts),
            MAX_COMPLETE_MULTIPART_UPLOAD_XML_BYTES
        );

        let parts = make_parts("GET", "/bucket/key", &[]);
        assert_eq!(
            buffered_body_limit_for_request_parts(EndpointKind::S3Only, &parts),
            MAX_BUFFERED_CONTROL_BODY_SIZE
        );
    }

    #[test]
    fn streaming_body_frame_timeout_uses_captured_route_deadline() {
        let tmp = test_util::tempdir();
        let cluster = open_dynamic_test_storage_cluster(tmp.path());
        let handle = test_storage_route_handle(Arc::clone(&cluster));
        let admission = storage::clock::with_time_override(1_000, || {
            cluster
                .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
            handle.admit_current_route().unwrap()
        });

        storage::clock::with_time_override(2_000, || {
            assert_eq!(
                route_bounded_body_frame_timeout(Some(&admission), Duration::from_secs(30))
                    .unwrap(),
                Duration::from_secs(3)
            );
        });
        storage::clock::with_time_override(5_000, || {
            assert!(matches!(
                route_bounded_body_frame_timeout(Some(&admission), Duration::from_secs(30)),
                Err(ServerError::SlowDown)
            ));
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn route_publication_interrupts_an_already_renewed_body_frame_wait() {
        let clock = storage::test_support::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        initial
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
        let admission = storage_handle.admit_current_route().unwrap();
        initial
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(100_000).unwrap());

        let (polled_tx, polled_rx) = tokio::sync::oneshot::channel();
        let waiter = tokio::spawn(async move {
            let mut polled_tx = Some(polled_tx);
            let pending_frame = std::future::poll_fn(move |_| {
                if let Some(polled_tx) = polled_tx.take() {
                    let _ = polled_tx.send(());
                }
                std::task::Poll::<()>::Pending
            });
            wait_for_route_bounded_body_frame(
                Some(&admission),
                Duration::from_secs(60),
                || {},
                pending_frame,
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(5), polled_rx)
            .await
            .expect("body-frame wait was not polled")
            .expect("body-frame wait dropped its progress sender");

        // The wait sampled the renewed deadline while the route was open. Once
        // publication starts, it must wake and reapply the original admission
        // deadline instead of retaining that renewal.
        clock.set(5_000);
        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            storage::clock::with_time_override(5_000, || {
                runtime_handle.install(installed_candidate).unwrap();
            });
        });
        let outcome = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("publication did not interrupt the renewed body-frame wait")
            .expect("body-frame waiter panicked");
        assert!(matches!(
            outcome,
            RouteBoundedBodyWait::RouteInvalid(ServerError::SlowDown)
        ));
        tokio::task::spawn_blocking(move || installer.join().unwrap())
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));
    }

    async fn assert_route_publication_interrupts_operation_body_wait(
        operation: RouteBoundedBodyOperation,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const PROGRESS_TIMEOUT: Duration = Duration::from_secs(30);

        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle.clone());
        let bucket = match operation {
            RouteBoundedBodyOperation::PostObject => "post-publication-wakeup-bucket",
            RouteBoundedBodyOperation::UploadPart => "part-publication-wakeup-bucket",
            RouteBoundedBodyOperation::PutObject => {
                panic!("this regression helper is specific to POST Object and UploadPart")
            }
        };
        let upload_id = match operation {
            RouteBoundedBodyOperation::PostObject => {
                create_test_bucket(&frontend, bucket);
                None
            }
            RouteBoundedBodyOperation::UploadPart => {
                Some(create_test_bucket_and_upload(&frontend, bucket, "key"))
            }
            RouteBoundedBodyOperation::PutObject => unreachable!(),
        };
        initial.test_store_route_map_validity(long_lived_test_route_map_validity());

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let hook = Arc::new(move |observed_operation| {
            if observed_operation != operation {
                return;
            }
            let Some(entered_tx) = entered_tx.lock().unwrap().take() else {
                return;
            };
            entered_tx.send(()).unwrap();
        });
        let config = ServeConfig {
            body_idle_timeout: Duration::from_secs(60),
            route_bounded_body_wait_hook: Some(hook),
            ..ServeConfig::default()
        };
        let (addr, _server_guard) =
            start_test_server_with_config(Arc::clone(&frontend), config, 1).await;
        let mut client = tokio::net::TcpStream::connect(&addr).await.unwrap();

        match operation {
            RouteBoundedBodyOperation::PostObject => {
                let fields = sign_post_policy_fields(bucket, "key", &[], &[]);
                let (content_type, prefix, suffix) =
                    build_streaming_multipart_parts(&fields, "upload.bin");
                let content_length = prefix.len() + 1024 + suffix.len();
                let request = format!(
                    "POST /{bucket} HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Type: {content_type}\r\n\
Content-Length: {content_length}\r\n\
Connection: close\r\n\r\n"
                );
                client.write_all(request.as_bytes()).await.unwrap();
                client.write_all(&prefix).await.unwrap();
            }
            RouteBoundedBodyOperation::UploadPart => {
                let upload_id = upload_id.as_deref().unwrap();
                let uri = format!("/{bucket}/key?partNumber=1&uploadId={upload_id}");
                let payload = vec![b'p'; 1024];
                let signed = sign_headers("PUT", &uri, &addr, &payload, &[]);
                let request = format!(
                    "PUT {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
                    signed.authorization,
                    signed.amz_date,
                    signed.amz_content_sha256,
                    payload.len(),
                );
                client.write_all(request.as_bytes()).await.unwrap();
            }
            RouteBoundedBodyOperation::PutObject => unreachable!(),
        }
        client.flush().await.unwrap();

        tokio::task::spawn_blocking(move || {
            entered_rx
                .recv_timeout(PROGRESS_TIMEOUT)
                .expect("operation did not enter its authorized body-frame wait");
        })
        .await
        .unwrap();

        // The operation already sampled the long-lived lease. Expire the
        // current generation without sending another body frame, then begin
        // publication. Only the publication wakeup can make this request
        // reapply its frozen admission deadline and release the route.
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            runtime_handle.install(installed_candidate).unwrap();
        });

        // Do not wait separately for the transient Draining state here. The
        // publication can interrupt the body-frame wait and return to Open
        // before a separate observer acquires the admission-gate lock. Such
        // an observer would then miss the completed transition and wait
        // forever. The bounded join proves publication completed, while the
        // candidate and response assertions below prove that this exact
        // publication interrupted the admitted request.
        tokio::time::timeout(
            PROGRESS_TIMEOUT,
            tokio::task::spawn_blocking(move || installer.join().unwrap()),
        )
        .await
        .expect("publication did not interrupt the operation body-frame wait")
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));

        let mut response = Vec::new();
        tokio::time::timeout(PROGRESS_TIMEOUT, client.read_to_end(&mut response))
            .await
            .expect("interrupted operation did not return a response")
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
        assert_eq!(
            storage::test_support::stream_upload_session_count(&initial).unwrap(),
            0,
            "publication interruption must abort the retained streaming session"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn post_object_publication_interrupts_an_already_waiting_body_frame() {
        assert_route_publication_interrupts_operation_body_wait(
            RouteBoundedBodyOperation::PostObject,
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn upload_part_publication_interrupts_an_already_waiting_body_frame() {
        assert_route_publication_interrupts_operation_body_wait(
            RouteBoundedBodyOperation::UploadPart,
        )
        .await;
    }

    /// Build a minimal `http::request::Parts` for testing `is_streaming_write`.
    fn make_parts(method: &str, uri: &str, headers: &[(&str, &str)]) -> http::request::Parts {
        let mut builder = http::Request::builder().method(method).uri(uri);
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        let (parts, _body) = builder.body(()).unwrap().into_parts();
        parts
    }

    fn make_s3req(method: &str, uri: &str, headers: &[(&str, &str)]) -> S3Request {
        S3Request::from_hyper_headers(make_parts(method, uri, headers), TransportSecurity::Tls, 0)
            .unwrap()
    }

    fn setup_frontend(dir: &std::path::Path) -> Arc<HttpFrontend> {
        let storage_cluster = storage::test_support::open_default_test_storage_cluster(dir);
        let storage_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
        setup_frontend_with_storage_handle(storage_handle)
    }

    fn setup_dynamic_frontend(dir: &std::path::Path) -> Arc<HttpFrontend> {
        let storage_cluster = open_dynamic_test_storage_cluster(dir);
        let storage_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
        setup_frontend_with_storage_handle(storage_handle)
    }

    fn setup_frontend_with_storage_handle(
        storage_handle: storage::StorageClusterRouteHandle,
    ) -> Arc<HttpFrontend> {
        setup_frontend_with_storage_handle_and_key_provider(
            storage_handle,
            test_managed_key_provider(),
        )
    }

    fn test_managed_key_provider() -> StaticManagedKeyProvider {
        StaticManagedKeyProvider::single(
            ManagedWrappingKeyConfig::from_base64(1, TEST_SSE_S3_WRAPPING_KEY_B64).unwrap(),
        )
    }

    fn setup_frontend_with_storage_handle_and_key_provider(
        storage_handle: storage::StorageClusterRouteHandle,
        sse_s3_provider: StaticManagedKeyProvider,
    ) -> Arc<HttpFrontend> {
        Arc::new(test_frontend_with_encryption(storage_handle, sse_s3_provider, None))
    }

    fn test_frontend_with_encryption(
        storage_handle: storage::StorageClusterRouteHandle,
        sse_s3_provider: StaticManagedKeyProvider,
        validator: Option<server_core::sse::SseCustomerValidatorConfig>,
    ) -> HttpFrontend {
        let test_storage_cluster = storage_handle.current();
        let coordinator = server_core::coordinator::Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
                storage_handle,
                "us-east-1".to_string(),
                validator,
                sse_s3_provider,
                server_core::coordinator::BackgroundWorkerMode::none(),
            )
            .unwrap();
        let mut credentials = auth::CredentialStore::new();
        credentials
            .add(
                TEST_ACCESS_KEY.to_string(),
                auth::SecretKey::new(TEST_SECRET_KEY.to_string()),
            )
            .unwrap();
        HttpFrontend {
            coordinator: Arc::new(coordinator),
            identity_provider: auth::IdentityProvider::in_memory(credentials)
                .expect("initialize session-token key ring"),
            host_id: Arc::<str>::from("host-id"),
            test_storage_cluster,
            actual_cors_metadata_lookup_count: std::sync::atomic::AtomicUsize::new(0),
            test_part_finalize_handoff: None,
            test_retained_upload_part_fixture: None,
        }
    }

    fn create_test_bucket(frontend: &HttpFrontend, bucket: &str) {
        let requester = server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY);
        frontend
            .coordinator
            .create_bucket(&crate::coordinator::CreateBucketRequest {
                name: storage::BucketName::try_from(bucket.to_string()).unwrap(),
                requester,
                namespace: s3_types::BucketNamespace::Global,
                acl: crate::coordinator::CreateBucketAcl::DefaultPrivate,
                ownership: crate::coordinator::BucketObjectOwnership::ObjectWriter,
                object_lock_enabled: false,
            })
            .unwrap();
    }

    fn object_request(bucket: &str, key: &str) -> crate::coordinator::ObjectRequest<'static> {
        crate::coordinator::ObjectRequest::new(
            storage::BucketName::try_from(bucket.to_string()).unwrap(),
            storage::ObjectKey::try_from(key.to_string()).unwrap(),
            server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
            None,
        )
    }

    fn bucket_request(bucket: &str) -> crate::coordinator::BucketRequest<'static> {
        crate::coordinator::BucketRequest::new(
            storage::BucketName::try_from(bucket.to_string()).unwrap(),
            server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY),
            None,
        )
    }

    fn put_test_object(frontend: &HttpFrontend, bucket: &str, key: &str, data: &[u8]) {
        frontend
            .coordinator
            .put_object(&crate::coordinator::PutObjectRequest {
                object: object_request(bucket, key),
                data,
                metadata: &MetadataBlob::new(),
                system_metadata: &server_core::system_metadata::SystemMetadata::EMPTY,
                tags: None,
                cond: &crate::conditional::WriteCondition::default(),
                acl: crate::coordinator::PutObjectAcl::None.into(),
                policy_context: crate::coordinator::PutObjectPolicyContext::default(),
                object_lock: s3_types::ObjectLockState::default(),
                encryption: crate::coordinator::WriteEncryptionRequest::none(),
            })
            .unwrap();
    }

    fn create_test_bucket_and_upload(frontend: &HttpFrontend, bucket: &str, key: &str) -> String {
        create_test_bucket_and_upload_with_checksum(frontend, bucket, key, None)
    }

    fn create_test_bucket_and_upload_with_checksum(
        frontend: &HttpFrontend, bucket: &str, key: &str,
        checksum: Option<checksum::MultipartChecksumConfig>,
    ) -> String {
        create_test_bucket(frontend, bucket);
        let requester = server_core::coordinator::test_helpers::requester(TEST_ACCESS_KEY);
        frontend
            .coordinator
            .create_multipart_upload(&crate::coordinator::CreateMultipartUploadRequest {
                object: crate::coordinator::ObjectRequest::new(
                    storage::BucketName::try_from(bucket.to_string()).unwrap(),
                    storage::ObjectKey::try_from(key.to_string()).unwrap(),
                    requester,
                    None,
                ),
                metadata: &MetadataBlob::new(),
                system_metadata: &server_core::system_metadata::SystemMetadata::EMPTY,
                tags: None,
                checksum,
                acl: crate::coordinator::PutObjectAcl::None.into(),
                policy_context: crate::coordinator::PutObjectPolicyContext::default(),
                object_lock: s3_types::ObjectLockState::default(),
                encryption: crate::coordinator::WriteEncryptionRequest::none(),
            })
            .unwrap()
            .upload_id
            .to_string()
    }

    async fn start_test_server(frontend: Arc<HttpFrontend>) -> (String, ServerGuard) {
        start_test_server_with_config(frontend, ServeConfig::default(), 8).await
    }

    async fn start_test_server_with_config(
        frontend: Arc<HttpFrontend>,
        config: ServeConfig,
        request_slots: usize,
    ) -> (String, ServerGuard) {
        start_test_server_with_bind_addr(frontend, config, request_slots, "127.0.0.1:0").await
    }

    async fn start_test_server_with_bind_addr(
        frontend: Arc<HttpFrontend>,
        config: ServeConfig,
        request_slots: usize,
        bind_addr: &str,
    ) -> (String, ServerGuard) {
        let std_listener = TcpListener::bind(bind_addr).expect("bind");
        let addr = std_listener.local_addr().unwrap().to_string();
        std_listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();

        let header_read_timeout = config.header_read_timeout;
        let host_id = frontend.host_id.clone();
        let segment_buffer_pool_slots = request_slots.max(1);
        let state = Arc::new(ServerState {
            pool: vec![frontend],
            host_id,
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(request_slots)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(
                u64::try_from(request_slots).unwrap_or(u64::MAX),
            ),
            segment_buffer_pool: SegmentBufferPool::new(segment_buffer_pool_slots),
            config,
            endpoint_kind: EndpointKind::S3Only,
        });

        let handle = tokio::spawn(async move {
            loop {
                let (stream, addr) = listener.accept().await.expect("accept");
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    serve_connection(
                        state,
                        TokioIo::new(stream),
                        header_read_timeout,
                        TransportSecurity::InsecureHttp,
                        None,
                        Some(canonical_source_ip(addr.ip())),
                    )
                    .await;
                });
            }
        });

        (addr, ServerGuard(handle))
    }

    #[test]
    fn canonical_source_ip_maps_ipv4_mapped_ipv6_to_ipv4() {
        assert_eq!(
            canonical_source_ip("::ffff:127.0.0.1".parse().unwrap()),
            "127.0.0.1".parse::<IpAddr>().unwrap()
        );
        assert_eq!(
            canonical_source_ip("2001:db8::1".parse().unwrap()),
            "2001:db8::1".parse::<IpAddr>().unwrap()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ipv4_client_on_ipv6_wildcard_listener_matches_ipv4_source_ip_policy() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "source-ip-bucket");
        put_test_object(
            &frontend,
            "source-ip-bucket",
            "source-ip-key",
            b"source-ip-body",
        );
        frontend
            .coordinator
            .put_bucket_policy(&crate::coordinator::PutBucketPolicyRequest {
                bucket: bucket_request("source-ip-bucket"),
                config: r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::source-ip-bucket/*","Condition":{"IpAddress":{"aws:SourceIp":"127.0.0.0/8"}}}]}"#,
                confirm_remove_self_bucket_access: false,
            })
            .unwrap();

        let (addr, _guard) =
            start_test_server_with_bind_addr(frontend, ServeConfig::default(), 8, "[::]:0").await;
        let port = addr
            .rsplit_once(':')
            .expect("IPv6 listener address should include port")
            .1;
        let mut stream = StdTcpStream::connect(format!("127.0.0.1:{port}")).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /source-ip-bucket/source-ip-key HTTP/1.1\r\n",
                    "Host: source-ip-bucket\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with("source-ip-body"), "{response}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_policy_time_is_captured_before_admission_and_body_wait() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let clock = storage::test_support::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "time-admission-bucket");
        put_test_object(&frontend, "time-admission-bucket", "time-key", b"time-body");
        frontend
            .coordinator
            .put_bucket_policy(&crate::coordinator::PutBucketPolicyRequest {
                bucket: bucket_request("time-admission-bucket"),
                config: r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::time-admission-bucket/*","Condition":{"DateEquals":{"aws:CurrentTime":"1970-01-01T00:00:01Z"}}}]}"#,
                confirm_remove_self_bucket_access: false,
            })
            .unwrap();

        let config = ServeConfig {
            body_idle_timeout: Duration::from_secs(5),
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 1).await;
        let inflight_before = observability::metrics_snapshot().inflight_requests;

        let mut holder = tokio::net::TcpStream::connect(&addr).await.unwrap();
        holder
            .write_all(
                concat!(
                    "GET /hold-bucket/hold-key HTTP/1.1\r\n",
                    "Host: hold-bucket\r\n",
                    "Content-Length: 4\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            while observability::metrics_snapshot().inflight_requests <= inflight_before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("body collection must retain the admitted foreground-request signal");

        let mut delayed = tokio::net::TcpStream::connect(&addr).await.unwrap();
        delayed
            .write_all(
                concat!(
                    "GET /time-admission-bucket/time-key HTTP/1.1\r\n",
                    "Host: time-admission-bucket\r\n",
                    "Content-Length: 4\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(50)).await;
        clock.set(2_000);
        drop(holder);
        tokio::time::sleep(Duration::from_millis(50)).await;
        delayed.write_all(b"body").await.unwrap();

        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), delayed.read_to_end(&mut response))
            .await
            .expect("response should arrive")
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(
            response.starts_with("HTTP/1.1 200"),
            "request should use admission timestamp captured before clock advance: {response}"
        );
        assert!(response.ends_with("time-body"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn buffered_body_absolute_deadline_does_not_reset_on_steady_chunks() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            body_idle_timeout: Duration::from_millis(200),
            pre_auth_body_timeout: Duration::from_millis(80),
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 8).await;
        let mut client = tokio::net::TcpStream::connect(&addr).await.unwrap();
        client
            .write_all(
                format!(
                    "POST /deadline-bucket?delete HTTP/1.1\r\n\
Host: {addr}\r\n\
Transfer-Encoding: chunked\r\n\
Connection: close\r\n\r\n\
1\r\na\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        client.write_all(b"1\r\nb\r\n").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        client.write_all(b"1\r\nc\r\n").await.unwrap();

        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), async {
            let mut chunk = [0u8; 4096];
            loop {
                let read = client.read(&mut chunk).await.unwrap();
                assert!(read > 0, "response ended before its body was complete");
                response.extend_from_slice(&chunk[..read]);
                let text = String::from_utf8_lossy(&response);
                if let Some(header_end) = text.find("\r\n\r\n") {
                    let headers = &text[..header_end];
                    if response_body_complete(&response, header_end, headers) {
                        break;
                    }
                }
            }
        })
        .await
        .expect("absolute pre-authentication body deadline should respond");

        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("request body authentication deadline expired"),
            "{response}"
        );
    }

    #[test]
    fn pre_auth_body_frame_deadline_preserves_absolute_cap() {
        let absolute_deadline = TokioInstant::now() + Duration::from_secs(1);
        assert_eq!(
            pre_auth_body_frame_deadline(Duration::from_secs(30), absolute_deadline).unwrap(),
            absolute_deadline
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pre_auth_body_frame_expiry_wins_over_a_ready_frame() {
        let absolute_deadline = TokioInstant::now() + Duration::from_secs(1);
        let frame_consumed = std::cell::Cell::new(false);
        let frame = async {
            tokio::time::advance(Duration::from_secs(2)).await;
            frame_consumed.set(true);
            b"ready frame"
        };

        let error = await_pre_auth_body_frame(frame, Duration::from_secs(30), absolute_deadline)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ServerError::InvalidRequest { reason }
                if reason == "request body authentication deadline expired"
        ));
        assert!(
            !frame_consumed.get(),
            "the timer must win before the expired ready frame is consumed"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn buffered_invalid_signature_precedes_expired_route_admission() {
        let tmp = test_util::tempdir();
        let storage_cluster = open_dynamic_test_storage_cluster(tmp.path());
        let storage_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
        let frontend = setup_frontend_with_storage_handle(storage_handle);
        create_test_bucket(&frontend, "mybucket");
        frontend
            .coordinator
            .put_bucket_cors(&crate::coordinator::PutBucketConfigRequest {
                bucket: bucket_request("mybucket"),
                config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
            })
            .unwrap();
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
        storage_cluster.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
        assert!(matches!(
            frontend.coordinator.admit_storage_route_for_request(),
            Err(ServerError::SlowDown)
        ));

        let signed = sign_headers("GET", "/mybucket/key", &addr, b"", &[]);
        let mut invalid_authorization = signed.authorization;
        let replacement = if invalid_authorization.ends_with('0') {
            "1"
        } else {
            "0"
        };
        invalid_authorization.replace_range(invalid_authorization.len() - 1.., replacement);
        let request = format!(
            "GET /mybucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {invalid_authorization}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Origin: https://example.com\r\n\
Connection: close\r\n\r\n",
            signed.amz_date, signed.amz_content_sha256
        );
        let response = send_raw_http_request(&addr, &request, b"");

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected SignatureDoesNotMatch rather than route admission failure: {response}"
        );
        assert!(
            response.contains("<Code>SignatureDoesNotMatch</Code>"),
            "{response}"
        );
        assert!(
            !response.contains("<Code>OperationAborted</Code>"),
            "{response}"
        );
        assert!(
            !response
                .to_ascii_lowercase()
                .contains("access-control-allow-origin"),
            "expired route admission must suppress CORS enrichment: {response}"
        );
        assert_eq!(
            frontend.test_actual_cors_metadata_lookup_count(),
            0,
            "expired route admission must prevent the CORS metadata lookup"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn in_flight_streaming_put_blocks_runtime_map_publication_until_cleanup_finishes() {
        use tokio::io::AsyncWriteExt;

        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle.clone());
        create_test_bucket(&frontend, "route-admission-bucket");
        let config = ServeConfig {
            body_idle_timeout: Duration::from_secs(60),
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 1).await;

        let payload = b"route-admission-body";
        let signed = sign_streaming_headers(
            "PUT",
            "/route-admission-bucket/key",
            &addr,
            payload.len(),
            &[],
        );
        let wire = build_signed_chunked_body(&signed, payload);
        let request = format!(
            "PUT /route-admission-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            payload.len(),
            wire.len()
        );
        let mut client = tokio::net::TcpStream::connect(&addr).await.unwrap();
        client.write_all(request.as_bytes()).await.unwrap();
        client.write_all(&wire[..1]).await.unwrap();
        client.flush().await.unwrap();

        let admitted_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            admitted_handle.test_wait_until_route_request_is_admitted();
        })
        .await
        .unwrap();

        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let install_handle = runtime_handle.clone();
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            install_handle.install(installed_candidate).unwrap();
        });

        let pending_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            pending_handle.test_wait_until_route_publication_is_pending();
        })
        .await
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &initial));

        drop(client);
        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || installer.join().unwrap()),
        )
        .await
        .expect("runtime-map publication should finish after the request disconnects")
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn expired_streaming_put_route_releases_publication_before_client_disconnects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const PROGRESS_TIMEOUT: Duration = Duration::from_secs(30);

        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle.clone());
        create_test_bucket(&frontend, "route-expiry-bucket");
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(
                storage::clock::current_time_millis().saturating_add(3_600_000),
            )
            .unwrap(),
        );
        let config = ServeConfig {
            body_idle_timeout: Duration::from_secs(60),
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 1).await;

        let payload = vec![b'r'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1024];
        let signed = sign_headers("PUT", "/route-expiry-bucket/key", &addr, &payload, &[]);
        let request = format!(
            "PUT /route-expiry-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Content-Length: {}\r\n\
\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            payload.len()
        );
        let mut client = tokio::net::TcpStream::connect(&addr).await.unwrap();
        client.write_all(request.as_bytes()).await.unwrap();
        client
            .write_all(&payload[..crate::coordinator::INTERNAL_SEGMENT_SIZE + 1])
            .await
            .unwrap();
        client.flush().await.unwrap();

        let admitted_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            admitted_handle.test_wait_until_route_request_is_admitted();
        })
        .await
        .unwrap();

        let bucket = storage::BucketName::try_from("route-expiry-bucket".to_string()).unwrap();
        let key = storage::ObjectKey::try_from("key".to_string()).unwrap();
        let session_id = tokio::time::timeout(PROGRESS_TIMEOUT, async {
            loop {
                let session_ids = storage::test_support::stream_upload_session_ids_for_object(
                    &initial, &bucket, &key,
                )
                .unwrap();
                if let [session_id] = session_ids.as_slice() {
                    if initial
                        .test_capture_stream_upload_payload(&bucket, &key, session_id)
                        .is_ok_and(|payload| !payload.is_empty())
                    {
                        break session_id.clone();
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("streaming PUT must promote and publish a staged segment before expiry");
        let staged_payload = initial
            .test_capture_stream_upload_payload(&bucket, &key, &session_id)
            .unwrap();
        assert!(!staged_payload.is_empty());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
            .unwrap());
        assert!(initial
            .test_stream_upload_reservation_exists(&bucket, &key, &session_id)
            .unwrap());

        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let install_handle = runtime_handle.clone();
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            install_handle.install(installed_candidate).unwrap();
        });

        let pending_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            pending_handle.test_wait_until_route_publication_is_pending();
        })
        .await
        .unwrap();
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
        client
            .write_all(&payload[crate::coordinator::INTERNAL_SEGMENT_SIZE + 1..][..1])
            .await
            .unwrap();
        client.flush().await.unwrap();

        tokio::time::timeout(
            PROGRESS_TIMEOUT,
            tokio::task::spawn_blocking(move || installer.join().unwrap()),
        )
        .await
        .expect("route expiry should release publication while the client remains connected")
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));
        initial.test_store_route_map_validity(long_lived_test_route_map_validity());
        assert!(!storage::test_support::stream_upload_session_exists(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap());
        assert!(!initial
            .test_stream_upload_reservation_exists(&bucket, &key, &session_id)
            .unwrap());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_absent(&staged_payload)
            .unwrap());

        let mut response = Vec::new();
        tokio::time::timeout(PROGRESS_TIMEOUT, client.read_to_end(&mut response))
            .await
            .expect("expired streaming request should receive a response")
            .unwrap();
        let response = String::from_utf8_lossy(&response);
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "{response}"
        );
        assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn completed_cobblestone_chunked_streaming_put_keeps_connection_reusable() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "chunked-keepalive-bucket");
        let stream_finalization_count = Arc::new(AtomicUsize::new(0));
        let stream_finalization_count_for_hook = Arc::clone(&stream_finalization_count);
        let _stream_finalization_hook = frontend
            .test_storage_cluster
            .test_install_before_stream_put_finalize_command_id_hook(Arc::new(move || {
                stream_finalization_count_for_hook.fetch_add(1, Ordering::SeqCst);
            }));
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let payload = vec![
            b'p';
            crate::coordinator::INTERNAL_SEGMENT_SIZE
                + 2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN
                + 37
        ];
        let signed = sign_streaming_headers(
            "PUT",
            "/chunked-keepalive-bucket/key",
            &addr,
            payload.len(),
            &[],
        );
        let wire = build_signed_chunked_body(&signed, &payload);
        let put_request = format!(
            "PUT /chunked-keepalive-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
Transfer-Encoding: chunked\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            payload.len()
        );

        tokio::task::spawn_blocking(move || {
            let mut client = StdTcpStream::connect(&addr).unwrap();
            client.write_all(put_request.as_bytes()).unwrap();
            write!(client, "{:x}\r\n", wire.len()).unwrap();
            client.write_all(&wire).unwrap();
            client.write_all(b"\r\n0\r\n\r\n").unwrap();
            client.flush().unwrap();

            let put_response = read_http_response(&mut client, Duration::from_secs(3));
            assert!(put_response.starts_with("HTTP/1.1 200"), "{put_response}");
            assert!(
                !put_response
                    .to_ascii_lowercase()
                    .contains("connection: close"),
                "fully consumed chunked request must preserve keep-alive: {put_response}"
            );

            let signed_get = sign_headers(
                "GET",
                "/chunked-keepalive-bucket/key",
                &addr,
                b"",
                &[],
            );
            let get_request = format!(
                "GET /chunked-keepalive-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
                signed_get.authorization, signed_get.amz_date, signed_get.amz_content_sha256,
            );
            client.write_all(get_request.as_bytes()).unwrap();
            client.flush().unwrap();

            let get_response = read_http_response(&mut client, Duration::from_secs(3));
            assert!(get_response.starts_with("HTTP/1.1 200"), "{get_response}");
            assert!(
                get_response.as_bytes().ends_with(&payload),
                "second request on the keep-alive connection returned the wrong body: {get_response}"
            );
        })
        .await
        .unwrap();

        assert!(
            stream_finalization_count.load(Ordering::SeqCst) > 0,
            "the over-segment-boundary PUT must reach promoted stream finalization"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count_for_object(
                &frontend.test_storage_cluster,
                &storage::BucketName::try_from("chunked-keepalive-bucket".to_string()).unwrap(),
                &storage::ObjectKey::try_from("key".to_string()).unwrap(),
            )
            .unwrap(),
            0,
            "successful promoted PUT finalization must remove its durable stream session"
        );

        let persisted_codec = frontend
            .test_storage_cluster
            .test_observe_object_payload_codec(
                &storage::BucketName::try_from("chunked-keepalive-bucket".to_string()).unwrap(),
                &storage::ObjectKey::try_from("key".to_string()).unwrap(),
                s3_types::VersionId::Null,
            )
            .unwrap();
        assert!(persisted_codec.is_cobblestone_256_segment_v1());
        assert!(
            persisted_codec.is_object_subject_bound(),
            "promoted PUT finalization must bind DEK and checksum ciphertext to the exact object subject"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cobblestone_integrity_failures_abort_committed_socket_responses() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let bucket = "cobblestone-socket-failure-bucket";
        create_test_bucket(&frontend, bucket);
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let range_key = "range";
        let range_payload =
            vec![b'r'; 2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37];
        put_test_object(&frontend, bucket, range_key, &range_payload);
        let range_snapshot = frontend
            .test_storage_cluster
            .test_capture_object_payload(
                &storage::BucketName::try_from(bucket.to_string()).unwrap(),
                &storage::ObjectKey::try_from(range_key.to_string()).unwrap(),
                s3_types::VersionId::Null,
            )
            .unwrap();
        let range_parity_faults =
            storage::test_support::inject_object_payload_first_segment_parity_loss(
                &frontend.test_storage_cluster,
                &range_snapshot,
            )
            .unwrap();

        let range_value = format!(
            "bytes={}-{}",
            argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN - 3,
            argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 4
        );
        let range_uri = format!("/{bucket}/{range_key}");
        let signed_range = sign_headers(
            "GET",
            &range_uri,
            &addr,
            b"",
            &[("range", &range_value)],
        );
        let range_request = format!(
            "GET {range_uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Range: {range_value}\r\n\
Connection: close\r\n\r\n",
            signed_range.authorization, signed_range.amz_date, signed_range.amz_content_sha256,
        );
        let range_healthy_metrics_before = observability::metrics_snapshot();
        let range_healthy_response =
            send_raw_http_request_until_transport_end(&addr, &range_request, &[]);
        let range_healthy_metrics_after = observability::metrics_snapshot();
        let (range_healthy_headers, range_healthy_body) =
            split_raw_http_response(&range_healthy_response);
        assert!(
            range_healthy_headers.starts_with("HTTP/1.1 206"),
            "{range_healthy_headers}"
        );
        assert_eq!(
            range_healthy_body,
            &range_payload[argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN - 3
                ..argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 5],
            "removing parity alone changed the selected-record read"
        );
        assert_eq!(
            range_healthy_metrics_after.payload_read_repair_fallback_total,
            range_healthy_metrics_before.payload_read_repair_fallback_total,
            "missing parity must not make the healthy systematic range path fall back"
        );
        assert!(
            storage::test_support::object_payload_shard_faults_remain(
                &frontend.test_storage_cluster,
                &range_parity_faults,
            )
            .unwrap(),
            "the healthy systematic range read unexpectedly restored parity"
        );

        let range_record_faults =
            storage::test_support::inject_object_payload_first_record_failure(
                &frontend.test_storage_cluster,
                &range_snapshot,
            )
            .unwrap();
        let range_metrics_before = observability::metrics_snapshot();
        let range_response =
            send_raw_http_request_until_transport_end(&addr, &range_request, &[]);
        let range_metrics_after = observability::metrics_snapshot();
        // The body error can abort before Hyper flushes the response headers.
        if !range_response.is_empty() {
            let (range_headers, range_body) = split_raw_http_response(&range_response);
            assert!(
                range_headers.starts_with("HTTP/1.1 206"),
                "{range_headers}"
            );
            assert_eq!(response_content_length(range_headers), 8);
            assert!(
                range_body.is_empty(),
                "a failed selected-record read exposed plaintext after response commitment"
            );
        }
        assert_eq!(
            range_metrics_after.payload_read_aead_records_total
                - range_metrics_before.payload_read_aead_records_total,
            1,
            "the ranged read did not fail at its first selected Cobblestone record"
        );
        assert_eq!(
            range_metrics_after.payload_read_decrypted_bytes_total
                - range_metrics_before.payload_read_decrypted_bytes_total,
            0,
            "the failed first selected record exposed authenticated plaintext"
        );
        assert_eq!(
            range_metrics_after.payload_read_repair_fallback_total
                - range_metrics_before.payload_read_repair_fallback_total,
            1,
            "the selected-record failure did not enter full-segment reconstruction"
        );
        assert!(
            storage::test_support::object_payload_shard_faults_remain(
                &frontend.test_storage_cluster,
                &range_record_faults,
            )
            .unwrap(),
            "the ranged response unexpectedly repaired its injected record fault"
        );
        assert!(
            storage::test_support::object_payload_shard_faults_remain(
                &frontend.test_storage_cluster,
                &range_parity_faults,
            )
            .unwrap(),
            "the ranged response unexpectedly restored its missing parity"
        );

        let full_key = "full";
        let full_payload: Vec<u8> = (0..crate::coordinator::INTERNAL_SEGMENT_SIZE
            + 2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN
            + 37)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect();
        let full_uri = format!("/{bucket}/{full_key}");
        let signed_put = sign_streaming_headers("PUT", &full_uri, &addr, full_payload.len(), &[]);
        let aws_chunked = build_signed_chunked_body(&signed_put, &full_payload);
        let put_request = format!(
            "PUT {full_uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
Transfer-Encoding: chunked\r\n\
Connection: close\r\n\r\n",
            signed_put.authorization,
            signed_put.amz_date,
            signed_put.amz_content_sha256,
            full_payload.len()
        );
        let mut put_body = format!("{:x}\r\n", aws_chunked.len()).into_bytes();
        put_body.extend_from_slice(&aws_chunked);
        put_body.extend_from_slice(b"\r\n0\r\n\r\n");
        let put_response = send_raw_http_request(&addr, &put_request, &put_body);
        assert!(put_response.starts_with("HTTP/1.1 200"), "{put_response}");

        let full_snapshot = frontend
            .test_storage_cluster
            .test_capture_object_payload(
                &storage::BucketName::try_from(bucket.to_string()).unwrap(),
                &storage::ObjectKey::try_from(full_key.to_string()).unwrap(),
                s3_types::VersionId::Null,
            )
            .unwrap();
        assert_eq!(full_snapshot.segment_count(), 2);
        storage::test_support::inject_object_payload_last_segment_losses_beyond_parity(
            &frontend.test_storage_cluster,
            &full_snapshot,
        )
        .unwrap();

        let signed_get = sign_headers("GET", &full_uri, &addr, b"", &[]);
        let get_request = format!(
            "GET {full_uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
            signed_get.authorization, signed_get.amz_date, signed_get.amz_content_sha256,
        );
        let full_metrics_before = observability::metrics_snapshot();
        let full_response = send_raw_http_request_until_transport_end(&addr, &get_request, &[]);
        let full_metrics_after = observability::metrics_snapshot();
        // Hyper may encounter the body error before flushing even the headers.
        // An empty wire response is valid; any delivered body must still be an
        // authenticated prefix. The metrics below require reaching the failure.
        if !full_response.is_empty() {
            let (full_headers, full_body) = split_raw_http_response(&full_response);
            assert!(full_headers.starts_with("HTTP/1.1 200"), "{full_headers}");
            assert_eq!(response_content_length(full_headers), full_payload.len());
            assert!(
                full_body.len() <= crate::coordinator::INTERNAL_SEGMENT_SIZE,
                "the later-segment failure exposed bytes from the failing segment"
            );
            assert_eq!(
                full_body,
                &full_payload[..full_body.len()],
                "the transport exposed bytes outside the authenticated first-segment prefix"
            );
        }
        assert_eq!(
            full_metrics_after.payload_read_repair_fallback_total
                - full_metrics_before.payload_read_repair_fallback_total,
            1,
            "the later-segment loss did not reach full-segment reconstruction"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cobblestone_record_failures_abort_at_same_segment_boundaries() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let bucket = "cobblestone-record-failure-bucket";
        create_test_bucket(&frontend, bucket);
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
        let chunk_len = argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN;
        let payload: Vec<u8> = (0..2 * chunk_len + 37)
            .map(|index| u8::try_from(index % 251).unwrap())
            .collect();

        for (key, terminal, expected_aead_attempts, expected_decrypted_bytes) in [
            ("second-record", false, 2, chunk_len),
            ("terminal-record", true, 3, 2 * chunk_len),
        ] {
            put_test_object(&frontend, bucket, key, &payload);
            let uri = format!("/{bucket}/{key}");
            let signed = sign_headers("GET", &uri, &addr, b"", &[]);
            let request = format!(
                "GET {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256,
            );
            let snapshot = frontend
                .test_storage_cluster
                .test_capture_object_payload(
                    &storage::BucketName::try_from(bucket.to_string()).unwrap(),
                    &storage::ObjectKey::try_from(key.to_string()).unwrap(),
                    s3_types::VersionId::Null,
                )
                .unwrap();
            assert_eq!(snapshot.segment_count(), 1);
            let parity_faults =
                storage::test_support::inject_object_payload_first_segment_parity_loss(
                    &frontend.test_storage_cluster,
                    &snapshot,
                )
                .unwrap();
            let healthy_metrics_before = observability::metrics_snapshot();
            let healthy_response =
                send_raw_http_request_until_transport_end(&addr, &request, &[]);
            let healthy_metrics_after = observability::metrics_snapshot();
            let (healthy_headers, healthy_body) = split_raw_http_response(&healthy_response);
            assert!(
                healthy_headers.starts_with("HTTP/1.1 200"),
                "{healthy_headers}"
            );
            assert_eq!(healthy_body, payload);
            assert_eq!(
                healthy_metrics_after.payload_read_repair_fallback_total,
                healthy_metrics_before.payload_read_repair_fallback_total,
                "{key} missing parity changed the healthy systematic read path"
            );
            assert!(
                storage::test_support::object_payload_shard_faults_remain(
                    &frontend.test_storage_cluster,
                    &parity_faults,
                )
                .unwrap(),
                "{key} healthy systematic read unexpectedly restored parity"
            );

            let faults = if terminal {
                storage::test_support::inject_object_payload_terminal_record_failure(
                    &frontend.test_storage_cluster,
                    &snapshot,
                )
                .unwrap()
            } else {
                storage::test_support::inject_object_payload_second_record_failure(
                    &frontend.test_storage_cluster,
                    &snapshot,
                )
                .unwrap()
            };

            let metrics_before = observability::metrics_snapshot();
            let response = send_raw_http_request_until_transport_end(&addr, &request, &[]);
            let metrics_after = observability::metrics_snapshot();
            // Hyper can buffer the headers and first record, then abort on
            // the next body poll without flushing either to the socket.
            if !response.is_empty() {
                let (headers, body) = split_raw_http_response(&response);
                assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
                assert_eq!(response_content_length(headers), payload.len());
                assert!(
                    body.len() <= chunk_len,
                    "{key} failure exposed bytes from the failing or withheld record"
                );
                assert_eq!(
                    body,
                    &payload[..body.len()],
                    "{key} failure exposed bytes outside the authenticated first-record prefix"
                );
            }
            assert_eq!(
                metrics_after.payload_read_aead_records_total
                    - metrics_before.payload_read_aead_records_total,
                expected_aead_attempts,
                "{key} did not fail at the selected Cobblestone record"
            );
            assert_eq!(
                metrics_after.payload_read_decrypted_bytes_total
                    - metrics_before.payload_read_decrypted_bytes_total,
                u64::try_from(expected_decrypted_bytes).unwrap(),
                "{key} did not authenticate exactly the records preceding the selected failure"
            );
            assert_eq!(
                metrics_after.payload_read_repair_fallback_total
                    - metrics_before.payload_read_repair_fallback_total,
                1,
                "{key} did not enter full-segment reconstruction after authentication failed"
            );
            assert!(
                storage::test_support::object_payload_shard_faults_remain(
                    &frontend.test_storage_cluster,
                    &faults,
                )
                .unwrap(),
                "{key} unexpectedly repaired the injected record fault during the response"
            );
            assert!(
                storage::test_support::object_payload_shard_faults_remain(
                    &frontend.test_storage_cluster,
                    &parity_faults,
                )
                .unwrap(),
                "{key} unexpectedly restored parity during the failed response"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn completed_cobblestone_streaming_post_round_trips_over_socket() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "post-cobblestone-bucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let payload = vec![
            b'q';
            2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37
        ];
        let fields = sign_post_policy_fields("post-cobblestone-bucket", "key", &[], &[]);
        let (content_type, prefix, suffix) =
            build_streaming_multipart_parts(&fields, "payload.bin");
        let content_length = prefix.len() + payload.len() + suffix.len();
        let request = format!(
            "POST /post-cobblestone-bucket HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Type: {content_type}\r\n\
Content-Length: {content_length}\r\n\
Connection: close\r\n\r\n"
        );
        let body = [prefix.as_slice(), payload.as_slice(), suffix.as_slice()].concat();
        let post_response = send_raw_http_request(&addr, &request, &body);
        assert!(
            post_response.starts_with("HTTP/1.1 204"),
            "{post_response}"
        );

        let persisted_codec = frontend
            .test_storage_cluster
            .test_observe_object_payload_codec(
                &storage::BucketName::try_from("post-cobblestone-bucket".to_string()).unwrap(),
                &storage::ObjectKey::try_from("key".to_string()).unwrap(),
                s3_types::VersionId::Null,
            )
            .unwrap();
        assert!(persisted_codec.is_cobblestone_256_segment_v1());
        assert!(
            persisted_codec.is_object_subject_bound(),
            "POST finalization must bind DEK and checksum ciphertext to the exact object subject"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            0,
            "successful POST must remove its durable stream session"
        );

        let signed_get = sign_headers(
            "GET",
            "/post-cobblestone-bucket/key",
            &addr,
            b"",
            &[],
        );
        let get_request = format!(
            "GET /post-cobblestone-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
            signed_get.authorization, signed_get.amz_date, signed_get.amz_content_sha256,
        );
        let get_response = send_raw_http_request(&addr, &get_request, &[]);
        assert!(get_response.starts_with("HTTP/1.1 200"), "{get_response}");
        assert!(
            get_response.as_bytes().ends_with(&payload),
            "socket GET returned different POST payload"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn post_and_upload_part_acquire_cleanup_authority_before_creating_sessions() {
        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let storage_handle = test_storage_route_handle(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle);
        create_test_bucket(&frontend, "post-cleanup-authority-bucket");
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(
                storage::clock::current_time_millis().saturating_add(3_600_000),
            )
            .unwrap(),
        );

        let expire = Arc::clone(&initial);
        let hook = initial.test_install_before_retained_stream_cleanup_capability_hook(Arc::new(
            move || {
                expire.test_store_route_map_validity(
                    storage::RouteMapValidity::until_ms(storage::clock::current_time_millis())
                        .unwrap(),
                );
            },
        ));
        let request = make_s3req(
            "POST",
            "/post-cleanup-authority-bucket",
            &[("host", "localhost")],
        );
        let fields = sign_post_policy_fields("post-cleanup-authority-bucket", "key", &[], &[]);
        assert!(matches!(
            frontend.prepare_streaming_post_object(
                &request,
                "post-cleanup-authority-bucket",
                &fields,
                Some("upload.txt"),
            ),
            Err(ServerError::SlowDown)
        ));
        drop(hook);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&initial).unwrap(),
            0
        );

        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(
                storage::clock::current_time_millis().saturating_add(3_600_000),
            )
            .unwrap(),
        );
        let upload_id =
            create_test_bucket_and_upload(&frontend, "part-cleanup-authority-bucket", "key");
        let expire = Arc::clone(&initial);
        let hook = initial.test_install_before_retained_stream_cleanup_capability_hook(Arc::new(
            move || {
                expire.test_store_route_map_validity(
                    storage::RouteMapValidity::until_ms(storage::clock::current_time_millis())
                        .unwrap(),
                );
            },
        ));
        let uri = format!("/part-cleanup-authority-bucket/key?partNumber=1&uploadId={upload_id}");
        let signed = sign_headers("PUT", &uri, "localhost", b"", &[]);
        let request = make_s3req(
            "PUT",
            &uri,
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
            ],
        );
        assert!(matches!(
            frontend.prepare_streaming_part(
                &request,
                "part-cleanup-authority-bucket",
                "key",
                &upload_id,
                "1",
            ),
            Err(ServerError::SlowDown)
        ));
        drop(hook);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&initial).unwrap(),
            0
        );
    }

    #[test]
    fn expired_admission_guards_put_post_and_upload_part_initial_mutations() {
        let clock = storage::test_support::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let frontend = setup_dynamic_frontend(tmp.path());
        let storage_cluster = frontend.coordinator.storage_node_for_request();

        create_test_bucket(&frontend, "initial-mutation-post-bucket");
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());
        let hook_clock = clock.control();
        let hook = storage_cluster.test_install_after_retained_stream_cleanup_capability_hook(
            Arc::new(move || {
                hook_clock.set(2_000);
            }),
        );
        let post_request = make_s3req(
            "POST",
            "/initial-mutation-post-bucket",
            &[("host", "localhost")],
        );
        let fields = sign_post_policy_fields("initial-mutation-post-bucket", "key", &[], &[]);
        assert!(matches!(
            frontend.prepare_streaming_post_object(
                &post_request,
                "initial-mutation-post-bucket",
                &fields,
                Some("key"),
            ),
            Err(ServerError::SlowDown)
        ));
        assert!(frontend
            .coordinator
            .admit_storage_route_for_request()
            .is_err());
        drop(hook);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
            0
        );

        clock.set(1_000);
        create_test_bucket(&frontend, "initial-mutation-put-bucket");
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());
        let hook_clock = clock.control();
        let hook = storage_cluster.test_install_after_retained_stream_cleanup_capability_hook(
            Arc::new(move || {
                hook_clock.set(2_000);
            }),
        );
        let put_body = b"body";
        let signed = sign_headers(
            "PUT",
            "/initial-mutation-put-bucket/key",
            "localhost",
            put_body,
            &[],
        );
        let content_length = put_body.len().to_string();
        let put_request = make_s3req(
            "PUT",
            "/initial-mutation-put-bucket/key",
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
                ("content-length", &content_length),
            ],
        );
        assert!(matches!(
            frontend.prepare_streaming_put(
                &put_request,
                "initial-mutation-put-bucket",
                "key",
                false,
            ),
            Err(ServerError::SlowDown)
        ));
        assert!(frontend
            .coordinator
            .admit_storage_route_for_request()
            .is_err());
        drop(hook);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
            0
        );

        clock.set(1_000);
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
        let upload_id =
            create_test_bucket_and_upload(&frontend, "initial-mutation-part-bucket", "key");
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());
        let hook_clock = clock.control();
        let hook = storage_cluster.test_install_after_retained_stream_cleanup_capability_hook(
            Arc::new(move || {
                hook_clock.set(2_000);
            }),
        );
        let uri = format!("/initial-mutation-part-bucket/key?partNumber=1&uploadId={upload_id}");
        let signed = sign_headers("PUT", &uri, "localhost", b"", &[]);
        let part_request = make_s3req(
            "PUT",
            &uri,
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
            ],
        );
        assert!(matches!(
            frontend.prepare_streaming_part(
                &part_request,
                "initial-mutation-part-bucket",
                "key",
                &upload_id,
                "1",
            ),
            Err(ServerError::SlowDown)
        ));
        assert!(frontend
            .coordinator
            .admit_storage_route_for_request()
            .is_err());
        drop(hook);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
            0
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn expired_promoted_post_cleanup_handoff_does_not_block_route_publication() {
        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle.clone());
        create_test_bucket(&frontend, "post-route-expiry-bucket");
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(
                storage::clock::current_time_millis().saturating_add(3_600_000),
            )
            .unwrap(),
        );
        let request = make_s3req(
            "POST",
            "/post-route-expiry-bucket",
            &[("host", "localhost")],
        );
        let fields = sign_post_policy_fields("post-route-expiry-bucket", "key", &[], &[]);
        let ctx = Arc::new(
            frontend
                .prepare_streaming_post_object(
                    &request,
                    "post-route-expiry-bucket",
                    &fields,
                    Some("upload.txt"),
                )
                .unwrap(),
        );
        frontend
            .streaming_append_post_segment(&ctx, 0, b"promoted POST payload")
            .unwrap();
        let session_id = ctx.session_id().clone();
        let bucket = ctx.bucket().clone();
        let key = ctx.key().clone();
        let staged_payload = initial
            .test_capture_stream_upload_payload(&bucket, &key, &session_id)
            .unwrap();
        assert!(!staged_payload.is_empty());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
            .unwrap());
        let cleanup_after = storage::test_support::stream_upload_session_cleanup_after(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap()
        .expect("HTTP stream creation must persist its route cleanup deadline");

        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });
        let abort_guard = StreamingAbortGuard::new(&state);
        abort_guard.arm_post(&ctx);
        let retained_abort_failure = initial.test_fail_retained_stream_abort_with_contention();

        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let install_handle = runtime_handle.clone();
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            install_handle.install(installed_candidate).unwrap();
        });
        let pending_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            pending_handle.test_wait_until_route_publication_is_pending();
        })
        .await
        .unwrap();
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
        drop(ctx);
        drop(abort_guard);

        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || installer.join().unwrap()),
        )
        .await
        .expect("durable POST cleanup handoff and sleeping heartbeat must release publication")
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));
        tokio::time::timeout(Duration::from_secs(3), async {
            while retained_abort_failure.invocation_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("retained POST cleanup must be attempted before the durable handoff");
        initial.test_store_route_map_validity(long_lived_test_route_map_validity());
        assert!(storage::test_support::stream_upload_session_exists(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap());
        drop(retained_abort_failure);
        storage::clock::with_time_override(cleanup_after, || {
            initial.test_store_route_map_validity(
                storage::RouteMapValidity::until_ms(cleanup_after.saturating_add(1_000)).unwrap(),
            );
            assert_eq!(
                storage::test_support::sweep_abandoned_stream_upload_sessions(&initial, 60_000,),
                1,
                "the durable deadline must let independent current-route cleanup finish"
            );
        });
        assert!(!storage::test_support::stream_upload_session_exists(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap());
        assert!(!initial
            .test_stream_upload_reservation_exists(&bucket, &key, &session_id)
            .unwrap());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_absent(&staged_payload)
            .unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn expired_promoted_upload_part_cleanup_handoff_does_not_block_publication() {
        let tmp = test_util::tempdir();
        let initial = open_dynamic_test_storage_cluster(&tmp.path().join("initial"));
        let (runtime_handle, storage_handle) =
            test_dynamic_storage_route_handles(Arc::clone(&initial));
        let frontend = setup_frontend_with_storage_handle(storage_handle.clone());
        let upload_id = create_test_bucket_and_upload(&frontend, "part-route-expiry-bucket", "key");
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(
                storage::clock::current_time_millis().saturating_add(3_600_000),
            )
            .unwrap(),
        );
        let uri = format!("/part-route-expiry-bucket/key?partNumber=1&uploadId={upload_id}");
        let signed = sign_headers("PUT", &uri, "localhost", b"", &[]);
        let request = make_s3req(
            "PUT",
            &uri,
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
            ],
        );
        let ctx = Arc::new(
            frontend
                .prepare_streaming_part(
                    &request,
                    "part-route-expiry-bucket",
                    "key",
                    &upload_id,
                    "1",
                )
                .unwrap(),
        );
        frontend
            .streaming_append_part_segment(&ctx, 0, b"promoted UploadPart payload")
            .unwrap();
        let session_id = ctx.session_id().clone();
        let bucket = ctx.bucket().clone();
        let key = ctx.key().clone();
        let staged_payload = initial
            .test_capture_stream_upload_payload(&bucket, &key, &session_id)
            .unwrap();
        assert!(!staged_payload.is_empty());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
            .unwrap());
        let cleanup_after = storage::test_support::stream_upload_session_cleanup_after(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap()
        .expect("UploadPart stream creation must persist its route cleanup deadline");

        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });
        let abort_guard = StreamingAbortGuard::new(&state);
        abort_guard.arm_part(&ctx);
        let retained_abort_failure = initial.test_fail_retained_stream_abort_with_contention();

        let candidate = open_dynamic_test_storage_cluster(&tmp.path().join("candidate"));
        let install_handle = runtime_handle.clone();
        let installed_candidate = Arc::clone(&candidate);
        let installer = std::thread::spawn(move || {
            install_handle.install(installed_candidate).unwrap();
        });
        let pending_handle = storage_handle.clone();
        tokio::task::spawn_blocking(move || {
            pending_handle.test_wait_until_route_publication_is_pending();
        })
        .await
        .unwrap();
        initial.test_store_route_map_validity(
            storage::RouteMapValidity::until_ms(storage::clock::current_time_millis()).unwrap(),
        );
        drop(ctx);
        drop(abort_guard);

        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || installer.join().unwrap()),
        )
        .await
        .expect("durable UploadPart cleanup handoff must release route publication")
        .unwrap();
        assert!(Arc::ptr_eq(&storage_handle.current(), &candidate));
        tokio::time::timeout(Duration::from_secs(3), async {
            while retained_abort_failure.invocation_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("retained UploadPart cleanup must be attempted before the durable handoff");
        initial.test_store_route_map_validity(long_lived_test_route_map_validity());
        assert!(storage::test_support::stream_upload_session_exists(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap());
        drop(retained_abort_failure);
        storage::clock::with_time_override(cleanup_after, || {
            initial.test_store_route_map_validity(
                storage::RouteMapValidity::until_ms(cleanup_after.saturating_add(1_000)).unwrap(),
            );
            assert_eq!(
                storage::test_support::sweep_abandoned_stream_upload_sessions(&initial, 60_000,),
                1,
                "the durable deadline must independently clean UploadPart state"
            );
        });
        assert!(!storage::test_support::stream_upload_session_exists(
            &initial,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap());
        assert!(initial
            .test_stream_upload_payload_snapshot_is_fully_absent(&staged_payload)
            .unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_endpoint_is_disabled_by_default() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let (addr, _guard) = start_test_server(frontend).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/metrics HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(
            !response.starts_with("HTTP/1.1 200"),
            "debug endpoint unexpectedly enabled by default: {response}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_metrics_endpoint_bypasses_request_admission() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let backfill_pg_id = u32::MAX - 17;
        for event in ["backfilled", "complete_succeeded"] {
            observability::emit_shard_backfill_event(
                "server_http_test",
                observability::ShardBackfillEventSummary {
                    pg_id: Some(backfill_pg_id),
                    event,
                    queue_depth: None,
                    shards_written: None,
                },
            );
        }
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/metrics HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response
            .to_ascii_lowercase()
            .contains("content-type: text/plain; charset=utf-8"));
        let body = response
            .split_once("\r\n\r\n")
            .map(|(_, body)| body)
            .expect("metrics response should include a body");
        let fixed_metrics: std::collections::HashMap<_, _> = body
            .lines()
            .filter_map(|line| {
                let (name, value) = line.split_once(' ')?;
                let value = value.parse::<u64>().ok()?;
                Some((name, value))
            })
            .collect();
        for (name, _) in observability::MetricsSnapshot::default().iter_named() {
            assert!(
                fixed_metrics.contains_key(name),
                "fixed metric {name} should be present in response:\n{response}"
            );
        }
        assert!(
            fixed_metrics.contains_key("frontend_storage_cluster_epoch"),
            "{response}"
        );
        assert!(
            fixed_metrics.contains_key(
                format!("shard_backfill_backfilled_by_pg_total{{pg_id=\"{backfill_pg_id}\"}}")
                    .as_str()
            ),
            "{response}"
        );
        assert!(
            fixed_metrics.contains_key(
                format!(
                    "shard_backfill_complete_succeeded_by_pg_total{{pg_id=\"{backfill_pg_id}\"}}"
                )
                .as_str()
            ),
            "{response}"
        );
    }

    #[test]
    fn frontend_runtime_map_refresh_diagnostics_redact_and_retain_last_failure() {
        let sentinel = "sentinel-bucket/sentinel-object/sentinel-upload-id";
        let status = storage::StorageClusterRuntimeMapRefreshLoopStatus {
            attempts: 9,
            successes: 4,
            failures: 5,
            fallback_recovery_attempts: 2,
            fallback_recovery_failures: 1,
            last_success: Some(storage::StorageClusterRuntimeMapRefreshLoopSuccess {
                cluster_epoch: storage::ClusterEpoch::new(17).unwrap(),
                route_map_validity: storage::RouteMapValidity::until_ms(42_000).unwrap(),
            }),
            last_failure: Some(storage::StorageClusterRuntimeMapRefreshLoopFailure {
                attempt: 7,
                kind: "control_plane_io_timeout",
            }),
            last_error: None,
        };
        let mut body = String::new();

        write_frontend_runtime_map_refresh_status(&mut body, &status);

        assert!(body.contains("frontend_runtime_map_refresh_attempt_total 9\n"));
        assert!(body.contains("frontend_runtime_map_refresh_success_total 4\n"));
        assert!(body.contains("frontend_runtime_map_refresh_failure_total 5\n"));
        assert!(body.contains("frontend_pending_command_fallback_recovery_attempt_total 2\n"));
        assert!(body.contains("frontend_pending_command_fallback_recovery_failure_total 1\n"));
        assert!(body.contains("frontend_runtime_map_refresh_last_success_epoch 17\n"));
        assert!(body.contains("frontend_runtime_map_refresh_last_success_valid_until_ms 42000\n"));
        assert!(body.contains("frontend_runtime_map_refresh_last_failure_present 1\n"));
        assert!(body.contains("frontend_runtime_map_refresh_last_failure_attempt 7\n"));
        assert!(body.contains(
            "frontend_runtime_map_refresh_last_failure_info{kind=\"control_plane_io_timeout\"} 1\n"
        ));

        let mut status_with_sensitive_current_error = status;
        status_with_sensitive_current_error.last_error =
            Some(format!("failed metadata recovery for {sentinel}"));
        let mut sensitive_body = String::new();
        write_frontend_runtime_map_refresh_status(
            &mut sensitive_body,
            &status_with_sensitive_current_error,
        );
        assert!(!sensitive_body.contains(sentinel));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_bucket_delete_attempt_endpoint_returns_absent_record() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "debug-attempt-bucket");
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/bucket-delete-attempt/%64ebug-attempt-bucket HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains("present=0"), "{response}");
        assert!(
            response.contains("bucket=\"debug-attempt-bucket\""),
            "{response}"
        );
        assert!(response.contains("bucket_row=present"), "{response}");
        assert!(response.contains("state=active"), "{response}");
        assert!(response.contains("cluster_epoch="), "{response}");
        assert!(response.contains("operation_epoch="), "{response}");
        assert!(response.contains("route_map_valid_until_ms="), "{response}");
        assert!(
            response.contains("bucket_pg_primary_node_id="),
            "{response}"
        );
        assert!(
            response.contains("durable_write_drain=absent"),
            "{response}"
        );
        assert!(
            response.contains("pending_metadata_command=absent"),
            "{response}"
        );
        assert!(response.contains("finalize_claim=absent"), "{response}");
        assert!(
            response.contains("object_version_samples_count=0"),
            "{response}"
        );
        assert!(
            response.contains("object_version_sample_errors_count=0"),
            "{response}"
        );
        assert!(
            response.contains("payload_reclaim_roots_count=0"),
            "{response}"
        );
        assert!(
            response.contains("payload_reclaim_root_errors_count=0"),
            "{response}"
        );
        assert!(
            response.contains("payload_reclaim_claims_count=0"),
            "{response}"
        );
        assert!(
            response.contains("payload_reclaim_claim_errors_count=0"),
            "{response}"
        );
        assert!(response.contains("attempt_outcome=absent"), "{response}");
        assert!(response.contains("pg_id="), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_object_payload_placement_reports_committed_segment() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "debug-placement-bucket");
        put_test_object(
            &frontend,
            "debug-placement-bucket",
            "nested/key",
            b"payload",
        );
        let bucket = BucketName::try_from("debug-placement-bucket".to_string()).unwrap();
        let key = ObjectKey::try_from("nested/key".to_string()).unwrap();
        let expected = frontend
            .coordinator
            .object_payload_placement_diagnostic(&bucket, &key);
        assert_eq!(
            expected.outcome(),
            ObjectPayloadPlacementDiagnosticOutcome::Success
        );
        let expected_body = expected.into_text();
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/object-payload-placement/debug-placement-bucket/nested%2Fkey HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with(&expected_body), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_object_payload_placement_failure_is_owner_rendered() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/object-payload-placement/missing-bucket/key HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 409"), "{response}");
        assert!(
            response.ends_with("object payload placement unavailable: metadata_failure\n"),
            "{response}"
        );
        assert!(!response.contains("bucket not found"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_metadata_checkpoint_record_endpoint_bypasses_request_admission() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "POST /__argmin/debug/metadata-checkpoint/record/0 HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Content-Length: 0\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response
            .to_ascii_lowercase()
            .contains("content-type: text/plain; charset=utf-8"));
        assert!(response.contains("pg_id=0"), "{response}");
        assert!(response.contains("scanned=1"), "{response}");
        assert!(response.contains("skipped_empty=1"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_metadata_checkpoint_failure_is_owner_rendered() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "POST /__argmin/debug/metadata-checkpoint/record/4294967295 HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Content-Length: 0\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 409"), "{response}");
        assert!(
            response
                .ends_with("pg_id=4294967295 checkpoint_record_failed=store_topology_failure\n"),
            "{response}"
        );
        assert!(!response.contains("cluster epoch"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_metadata_checkpoint_selector_grammar_is_storage_owned() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "POST /__argmin/debug/metadata-checkpoint/record/not-a-number HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Content-Length: 0\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));

        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(response.ends_with("invalid pg id\n"), "{response}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn local_debug_flight_recorder_dump_endpoint_is_explicit_post_only() {
        SUPPRESS_LOCAL_DEBUG_FLIGHT_RECORDER_DUMP.store(true, Ordering::SeqCst);
        struct ResetFlightRecorderDumpSuppression;
        impl Drop for ResetFlightRecorderDumpSuppression {
            fn drop(&mut self) {
                SUPPRESS_LOCAL_DEBUG_FLIGHT_RECORDER_DUMP.store(false, Ordering::SeqCst);
            }
        }
        let _reset_suppression = ResetFlightRecorderDumpSuppression;
        let dump_calls_before = LOCAL_DEBUG_FLIGHT_RECORDER_DUMP_CALLS.load(Ordering::SeqCst);

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            local_debug_endpoint: true,
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "GET /__argmin/debug/flight-recorder/dump HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");
        assert_eq!(
            LOCAL_DEBUG_FLIGHT_RECORDER_DUMP_CALLS.load(Ordering::SeqCst),
            dump_calls_before
        );

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        stream
            .write_all(
                concat!(
                    "POST /__argmin/debug/flight-recorder/dump HTTP/1.1\r\n",
                    "Host: localhost\r\n",
                    "Content-Length: 0\r\n",
                    "Connection: close\r\n",
                    "\r\n",
                )
                .as_bytes(),
            )
            .unwrap();
        let response = read_http_response(&mut stream, Duration::from_secs(3));
        assert!(response.starts_with("HTTP/1.1 204"), "{response}");
        assert_eq!(
            LOCAL_DEBUG_FLIGHT_RECORDER_DUMP_CALLS.load(Ordering::SeqCst),
            dump_calls_before + 1
        );
    }

    fn response_body_complete(buf: &[u8], header_end: usize, headers: &str) -> bool {
        let body_start = header_end + 4;
        if let Some(content_length) = headers.lines().find_map(|line| {
            let lower = line.to_lowercase();
            lower
                .strip_prefix("content-length: ")
                .map(|v| v.trim().parse::<usize>().unwrap_or(0))
        }) {
            return buf.len() >= body_start + content_length;
        }

        let is_chunked = headers.lines().any(|line| {
            let lower = line.to_lowercase();
            lower
                .strip_prefix("transfer-encoding: ")
                .is_some_and(|value| value.split(',').any(|part| part.trim() == "chunked"))
        });
        if !is_chunked {
            return body_start == buf.len();
        }

        let mut offset = body_start;
        while offset < buf.len() {
            let Some(line_end_rel) = buf[offset..].windows(2).position(|w| w == b"\r\n") else {
                return false;
            };
            let line_end = offset + line_end_rel;
            let size_line = match std::str::from_utf8(&buf[offset..line_end]) {
                Ok(line) => line,
                Err(_) => return false,
            };
            let size_hex = size_line.split(';').next().unwrap_or("").trim();
            let Ok(chunk_size) = usize::from_str_radix(size_hex, 16) else {
                return false;
            };
            offset = line_end + 2;
            if chunk_size == 0 {
                // The last-chunk line is followed directly by the trailer
                // section. With no trailers the section is one empty line,
                // so the complete terminator is `0\r\n\r\n`; there is no
                // additional chunk-data CRLF for the zero-sized last chunk.
                if buf.len() < offset + 2 {
                    return false;
                }
                if &buf[offset..offset + 2] == b"\r\n" {
                    return true;
                }
                return buf[offset..].windows(4).any(|window| window == b"\r\n\r\n");
            }
            let Some(chunk_end) = offset.checked_add(chunk_size) else {
                return false;
            };
            let Some(chunk_crlf_end) = chunk_end.checked_add(2) else {
                return false;
            };
            if buf.len() < chunk_crlf_end {
                return false;
            }
            if &buf[chunk_end..chunk_crlf_end] != b"\r\n" {
                return false;
            }
            offset = chunk_crlf_end;
        }

        false
    }

    #[test]
    fn response_body_complete_recognizes_chunked_last_chunk_and_trailers() {
        let headers = "HTTP/1.1 400 Bad Request\r\nTransfer-Encoding: chunked";
        let header_end = headers.len();

        let mut response = format!("{headers}\r\n\r\n").into_bytes();
        response.extend_from_slice(b"5\r\nhello\r\n0\r\n\r\n");
        assert!(response_body_complete(&response, header_end, headers));

        let mut incomplete = format!("{headers}\r\n\r\n").into_bytes();
        incomplete.extend_from_slice(b"5\r\nhello\r\n0\r\n");
        assert!(!response_body_complete(&incomplete, header_end, headers));

        let mut with_trailer = format!("{headers}\r\n\r\n").into_bytes();
        with_trailer.extend_from_slice(b"5\r\nhello\r\n0\r\nx-test: value\r\n\r\n");
        assert!(response_body_complete(&with_trailer, header_end, headers));
    }

    fn read_http_response(stream: &mut StdTcpStream, timeout: Duration) -> String {
        read_http_response_inner(stream, timeout, None)
            .unwrap_or_else(|message| panic!("{message}"))
    }

    fn read_http_response_stopping_writer(
        stream: &mut StdTcpStream,
        timeout: Duration,
        stop_writer: &AtomicBool,
    ) -> String {
        read_http_response_inner(stream, timeout, Some(stop_writer))
            .unwrap_or_else(|message| panic!("{message}"))
    }

    fn read_http_response_inner(
        stream: &mut StdTcpStream,
        timeout: Duration,
        stop_writer: Option<&AtomicBool>,
    ) -> Result<String, String> {
        let mut buf = Vec::with_capacity(8192);
        let mut tmp = [0u8; 4096];
        stream
            .set_read_timeout(Some(timeout))
            .expect("set read timeout");
        let mut writer_signaled = false;

        loop {
            match stream.read(&mut tmp) {
                Ok(0) => {
                    if stop_writer.is_some() {
                        return Err(format!(
                            "early HTTP response reached premature EOF before the response body was complete; partial response: {}",
                            String::from_utf8_lossy(&buf)
                        ));
                    }
                    break;
                }
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    if stop_writer.is_some() {
                        return Err(format!(
                            "early HTTP response read failed before the response body was complete: {error:?}; partial response: {}",
                            String::from_utf8_lossy(&buf)
                        ));
                    }
                    break;
                }
            }

            let text = String::from_utf8_lossy(&buf);
            if let Some(header_end) = text.find("\r\n\r\n") {
                // Stop uploading as soon as the early response starts
                // arriving, like a real client; the server's lingering
                // close then quiesces and delivers the rest of the body.
                if !writer_signaled {
                    if let Some(stop_writer) = stop_writer {
                        stop_writer.store(true, Ordering::Relaxed);
                        // Stop producing request bytes, but keep the socket's
                        // write half open until the complete response has
                        // arrived. Half-closing an incomplete Content-Length
                        // request can make Hyper terminate the connection
                        // while it is still delivering the response body.
                        writer_signaled = true;
                    }
                }
                let headers = &text[..header_end];
                if response_body_complete(&buf, header_end, headers) {
                    break;
                }
            }
        }

        Ok(String::from_utf8_lossy(&buf).into_owned())
    }

    #[test]
    fn early_http_response_reader_rejects_premature_chunked_eof() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test listener");
        let addr = listener.local_addr().expect("read test listener address");
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept test connection");
            stream
                .write_all(
                    b"HTTP/1.1 400 Bad Request\r\n\
Transfer-Encoding: chunked\r\n\
Connection: close\r\n\r\n",
                )
                .expect("write truncated response headers");
        });

        let mut stream = StdTcpStream::connect(addr).expect("connect to test listener");
        let stop_writer = AtomicBool::new(false);
        let error =
            read_http_response_inner(&mut stream, Duration::from_secs(1), Some(&stop_writer))
                .expect_err("truncated chunked response must fail");

        assert!(error.contains("premature EOF"), "{error}");
        assert!(error.contains("HTTP/1.1 400 Bad Request"), "{error}");
        assert!(stop_writer.load(Ordering::Relaxed));
        server.join().expect("join truncated response server");
    }

    fn denied_streaming_request_response(
        addr: &str,
        request_head: String,
        total_body_bytes: usize,
    ) -> (String, usize) {
        response_before_request_body_sent(addr, request_head, total_body_bytes)
    }

    fn response_before_request_body_sent(
        addr: &str,
        request_head: String,
        total_body_bytes: usize,
    ) -> (String, usize) {
        const WRITE_CHUNK_BYTES: usize = 1024;
        const WRITE_CHUNK_DELAY: Duration = Duration::from_millis(20);
        const RESPONSE_TIMEOUT: Duration = Duration::from_secs(15);

        let mut stream = StdTcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();

        let mut writer = stream.try_clone().unwrap();
        writer.set_nodelay(true).unwrap();

        let bytes_sent = Arc::new(AtomicUsize::new(0));
        let bytes_sent_writer = Arc::clone(&bytes_sent);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_writer = Arc::clone(&stop);
        let body_chunk = vec![b'x'; WRITE_CHUNK_BYTES];
        let writer_handle = std::thread::spawn(move || {
            writer.write_all(request_head.as_bytes()).unwrap();
            let chunk_count = total_body_bytes / WRITE_CHUNK_BYTES;
            for _ in 0..chunk_count {
                if stop_writer.load(Ordering::Relaxed) {
                    break;
                }
                match writer.write_all(&body_chunk) {
                    Ok(()) => {
                        bytes_sent_writer.fetch_add(WRITE_CHUNK_BYTES, Ordering::Relaxed);
                        std::thread::sleep(WRITE_CHUNK_DELAY);
                    }
                    Err(_) => break,
                }
            }
        });

        let response = read_http_response_stopping_writer(&mut stream, RESPONSE_TIMEOUT, &stop);
        stop.store(true, Ordering::Relaxed);
        writer_handle.join().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        (response, bytes_sent.load(Ordering::Relaxed))
    }

    fn denied_streaming_multipart_request_response(
        addr: &str,
        request_head: String,
        file_prefix: Vec<u8>,
        total_file_bytes: usize,
    ) -> (String, usize) {
        const WRITE_CHUNK_BYTES: usize = 1024;
        const WRITE_CHUNK_DELAY: Duration = Duration::from_millis(20);
        const RESPONSE_TIMEOUT: Duration = Duration::from_secs(15);

        let mut stream = StdTcpStream::connect(addr).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.write_all(request_head.as_bytes()).unwrap();
        stream.write_all(&file_prefix).unwrap();

        let mut writer = stream.try_clone().unwrap();
        writer.set_nodelay(true).unwrap();

        let bytes_sent = Arc::new(AtomicUsize::new(0));
        let bytes_sent_writer = Arc::clone(&bytes_sent);
        let stop = Arc::new(AtomicBool::new(false));
        let stop_writer = Arc::clone(&stop);
        let body_chunk = vec![b'x'; WRITE_CHUNK_BYTES];
        let writer_handle = std::thread::spawn(move || {
            let chunk_count = total_file_bytes / WRITE_CHUNK_BYTES;
            for _ in 0..chunk_count {
                if stop_writer.load(Ordering::Relaxed) {
                    break;
                }
                match writer.write_all(&body_chunk) {
                    Ok(()) => {
                        bytes_sent_writer.fetch_add(WRITE_CHUNK_BYTES, Ordering::Relaxed);
                        std::thread::sleep(WRITE_CHUNK_DELAY);
                    }
                    Err(_) => break,
                }
            }
        });

        let response = read_http_response_stopping_writer(&mut stream, RESPONSE_TIMEOUT, &stop);
        stop.store(true, Ordering::Relaxed);
        writer_handle.join().unwrap();
        let _ = stream.shutdown(Shutdown::Write);
        (response, bytes_sent.load(Ordering::Relaxed))
    }

    fn hmac_sha256(key: &[u8], data: &[u8]) -> hmac::Tag {
        hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), data)
    }

    #[allow(clippy::format_collect)]
    fn hex_encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{:02x}", b)).collect()
    }

    fn days_to_ymd(days: u64) -> (u64, u64, u64) {
        let z = days + 719468;
        let era = z / 146097;
        let doe = z - era * 146097;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let y = if m <= 2 { y + 1 } else { y };
        (y, m, d)
    }

    struct SignedHeaders {
        authorization: String,
        amz_date: String,
        amz_content_sha256: String,
    }

    struct SignedStreamingHeaders {
        authorization: String,
        amz_date: String,
        amz_content_sha256: &'static str,
        signing_key: [u8; 32],
        seed_signature: String,
        scope: String,
    }

    struct PresignedStreamingRequest {
        uri: String,
        headers: Vec<(String, String)>,
    }

    fn sign_headers(
        method: &str,
        uri: &str,
        host: &str,
        body: &[u8],
        extra_headers: &[(&str, &str)],
    ) -> SignedHeaders {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let days = secs / 86400;
        let (year, month, day) = days_to_ymd(days);
        let time_of_day = secs % 86400;
        let hour = time_of_day / 3600;
        let minute = (time_of_day % 3600) / 60;
        let second = time_of_day % 60;
        let date_long = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            year, month, day, hour, minute, second
        );
        let date_short = &date_long[..8];
        let content_sha256 = sha256_hex(body);
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let mut signed_header_pairs = vec![
            ("host", host),
            ("x-amz-content-sha256", content_sha256.as_str()),
            ("x-amz-date", date_long.as_str()),
        ];
        signed_header_pairs.extend_from_slice(extra_headers);
        signed_header_pairs.sort_by_key(|(name, _)| *name);

        let signed_headers = signed_header_pairs
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers = canonical_headers(&signed_header_pairs);
        let canonical_request = canonical_request(
            method,
            path,
            &canonical_query_string(query),
            &canonical_headers,
            &signed_headers,
            &content_sha256,
        );
        let canonical_hash = sha256_hex(canonical_request.as_bytes());
        let scope = format!("{}/us-east-1/s3/aws4_request", date_short);
        let string_to_sign = string_to_sign(&date_long, &scope, &canonical_hash);
        let signing_key = derive_signing_key(
            &auth::SecretKey::new(TEST_SECRET_KEY.to_string()),
            date_short,
            "us-east-1",
            "s3",
        );
        let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            TEST_ACCESS_KEY,
            scope,
            signed_headers,
            hex_encode(signature.as_ref())
        );

        SignedHeaders {
            authorization,
            amz_date: date_long,
            amz_content_sha256: content_sha256,
        }
    }

    fn sign_streaming_headers(
        method: &str,
        uri: &str,
        host: &str,
        decoded_content_length: usize,
        extra_headers: &[(&str, &str)],
    ) -> SignedStreamingHeaders {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let days = secs / 86400;
        let (year, month, day) = days_to_ymd(days);
        let time_of_day = secs % 86400;
        let hour = time_of_day / 3600;
        let minute = (time_of_day % 3600) / 60;
        let second = time_of_day % 60;
        let date_long = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            year, month, day, hour, minute, second
        );
        let date_short = &date_long[..8];
        let content_sha256 = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
        let decoded_content_length = decoded_content_length.to_string();
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let mut signed_header_pairs = vec![
            ("content-encoding", "aws-chunked"),
            ("host", host),
            ("x-amz-content-sha256", content_sha256),
            ("x-amz-date", date_long.as_str()),
            (
                "x-amz-decoded-content-length",
                decoded_content_length.as_str(),
            ),
        ];
        signed_header_pairs.extend_from_slice(extra_headers);
        signed_header_pairs.sort_by_key(|(name, _)| *name);

        let signed_headers = signed_header_pairs
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers = canonical_headers(&signed_header_pairs);
        let canonical_request = canonical_request(
            method,
            path,
            &canonical_query_string(query),
            &canonical_headers,
            &signed_headers,
            content_sha256,
        );
        let canonical_hash = sha256_hex(canonical_request.as_bytes());
        let scope = format!("{}/us-east-1/s3/aws4_request", date_short);
        let string_to_sign = string_to_sign(&date_long, &scope, &canonical_hash);
        let signing_key = derive_signing_key(
            &auth::SecretKey::new(TEST_SECRET_KEY.to_string()),
            date_short,
            "us-east-1",
            "s3",
        );
        let signature = hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes());
        let seed_signature = hex_encode(signature.as_ref());
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            TEST_ACCESS_KEY, scope, signed_headers, seed_signature
        );
        let mut signing_key_bytes = [0u8; 32];
        signing_key_bytes.copy_from_slice(signing_key.as_ref());

        SignedStreamingHeaders {
            authorization,
            amz_date: date_long,
            amz_content_sha256: content_sha256,
            signing_key: signing_key_bytes,
            seed_signature,
            scope,
        }
    }

    fn presign_streaming_request(
        method: &str,
        path_and_query: &str,
        host: &str,
        payload_hash: &str,
        decoded_content_length: usize,
        wire_content_length: usize,
        trailer: Option<&str>,
    ) -> PresignedStreamingRequest {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let days = secs / 86400;
        let (year, month, day) = days_to_ymd(days);
        let time_of_day = secs % 86400;
        let hour = time_of_day / 3600;
        let minute = (time_of_day % 3600) / 60;
        let second = time_of_day % 60;
        let amz_date = format!("{year:04}{month:02}{day:02}T{hour:02}{minute:02}{second:02}Z");
        let date = &amz_date[..8];
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let decoded_content_length = decoded_content_length.to_string();
        let wire_content_length = wire_content_length.to_string();
        let mut headers = vec![
            ("content-encoding".to_string(), "aws-chunked".to_string()),
            ("content-length".to_string(), wire_content_length),
            ("host".to_string(), host.to_string()),
            ("x-amz-content-sha256".to_string(), payload_hash.to_string()),
            (
                "x-amz-decoded-content-length".to_string(),
                decoded_content_length,
            ),
        ];
        if let Some(trailer) = trailer {
            headers.push(("x-amz-trailer".to_string(), trailer.to_string()));
        }
        headers.sort_by(|(left, _), (right, _)| left.cmp(right));
        let signed_headers = headers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let header_refs = headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        let canonical_headers = canonical_headers(&header_refs);
        let (path, operation_query) = path_and_query
            .split_once('?')
            .unwrap_or((path_and_query, ""));
        let credential = auth::canonical::uri_encode(&format!("{TEST_ACCESS_KEY}/{scope}"));
        let signed_headers_encoded = auth::canonical::uri_encode(&signed_headers);
        let mut query_without_signature = format!(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={credential}&X-Amz-Date={amz_date}&X-Amz-Expires=900&X-Amz-SignedHeaders={signed_headers_encoded}"
        );
        if !operation_query.is_empty() {
            query_without_signature.push('&');
            query_without_signature.push_str(operation_query);
        }
        let canonical_query = canonical_query_string(&query_without_signature);
        let canonical_request = canonical_request(
            method,
            path,
            &canonical_query,
            &canonical_headers,
            &signed_headers,
            payload_hash,
        );
        let string_to_sign =
            string_to_sign(&amz_date, &scope, &sha256_hex(canonical_request.as_bytes()));
        let signing_key = derive_signing_key(
            &auth::SecretKey::new(TEST_SECRET_KEY.to_string()),
            date,
            "us-east-1",
            "s3",
        );
        let signature =
            hex_encode(hmac_sha256(signing_key.as_ref(), string_to_sign.as_bytes()).as_ref());
        PresignedStreamingRequest {
            uri: format!("{path}?{query_without_signature}&X-Amz-Signature={signature}"),
            headers,
        }
    }

    fn chunk_signature(
        signing_key: &[u8],
        timestamp: &str,
        scope: &str,
        prev_sig: &str,
        chunk_data: &[u8],
    ) -> String {
        let empty_hash = sha256_hex(b"");
        let chunk_hash = sha256_hex(chunk_data);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{timestamp}\n{scope}\n{prev_sig}\n{empty_hash}\n{chunk_hash}"
        );
        hex_encode(hmac_sha256(signing_key, string_to_sign.as_bytes()).as_ref())
    }

    fn build_signed_chunked_body(sign: &SignedStreamingHeaders, data: &[u8]) -> Vec<u8> {
        build_signed_chunked_chunks(sign, &[data])
    }

    fn build_signed_chunked_chunks(sign: &SignedStreamingHeaders, chunks: &[&[u8]]) -> Vec<u8> {
        let mut wire = Vec::new();
        let mut previous = sign.seed_signature.clone();
        for data in chunks {
            let sig = chunk_signature(
                &sign.signing_key,
                &sign.amz_date,
                &sign.scope,
                &previous,
                data,
            );
            wire.extend_from_slice(
                format!("{:x};chunk-signature={sig}\r\n", data.len()).as_bytes(),
            );
            wire.extend_from_slice(data);
            wire.extend_from_slice(b"\r\n");
            previous = sig;
        }
        let terminal_sig = chunk_signature(
            &sign.signing_key,
            &sign.amz_date,
            &sign.scope,
            &previous,
            b"",
        );
        wire.extend_from_slice(format!("0;chunk-signature={terminal_sig}\r\n\r\n").as_bytes());
        wire
    }

    fn build_signed_chunked_body_with_bad_terminal_signature(
        sign: &SignedStreamingHeaders,
        data: &[u8],
    ) -> Vec<u8> {
        let chunk_sig = chunk_signature(
            &sign.signing_key,
            &sign.amz_date,
            &sign.scope,
            &sign.seed_signature,
            data,
        );

        let mut wire = Vec::new();
        wire.extend_from_slice(
            format!("{:x};chunk-signature={chunk_sig}\r\n", data.len()).as_bytes(),
        );
        wire.extend_from_slice(data);
        wire.extend_from_slice(b"\r\n");
        wire.extend_from_slice(format!("0;chunk-signature={}\r\n\r\n", "0".repeat(64)).as_bytes());
        wire
    }

    fn send_raw_http_request(addr: &str, request: &str, body: &[u8]) -> String {
        let mut stream = StdTcpStream::connect(addr).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        read_http_response(&mut stream, Duration::from_secs(5))
    }

    fn send_raw_http_request_until_transport_end(
        addr: &str,
        request: &str,
        body: &[u8],
    ) -> Vec<u8> {
        let mut stream = StdTcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        stream.flush().unwrap();

        let mut response = Vec::new();
        match stream.read_to_end(&mut response) {
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
                ) => {}
            Err(error) => panic!("response transport did not terminate promptly: {error:?}"),
        }
        response
    }

    fn split_raw_http_response(response: &[u8]) -> (&str, &[u8]) {
        let header_end = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .expect("response must contain complete HTTP headers");
        let headers = std::str::from_utf8(&response[..header_end])
            .expect("test response headers must be UTF-8");
        (headers, &response[header_end + 4..])
    }

    fn response_content_length(headers: &str) -> usize {
        headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .expect("response must declare Content-Length")
    }

    fn send_presigned_streaming_request(
        addr: &str,
        path_and_query: &str,
        payload_hash: &str,
        decoded_content_length: usize,
        trailer: Option<&str>,
        body: &[u8],
    ) -> String {
        let presigned = presign_streaming_request(
            "PUT",
            path_and_query,
            addr,
            payload_hash,
            decoded_content_length,
            body.len(),
            trailer,
        );
        let mut request = format!("PUT {} HTTP/1.1\r\n", presigned.uri);
        for (name, value) in presigned.headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        request.push_str("Connection: close\r\n\r\n");
        send_raw_http_request(addr, &request, body)
    }

    fn assert_signed_head_not_found(addr: &str, bucket: &str, key: &str) {
        let uri = format!("/{bucket}/{key}");
        let signed = sign_headers("HEAD", &uri, addr, &[], &[]);
        let request = format!(
            "HEAD {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let response = send_raw_http_request(addr, &request, &[]);
        assert!(
            response.starts_with("HTTP/1.1 404"),
            "expected 404 for unpublished object, got: {}",
            response.lines().next().unwrap_or("")
        );
    }

    fn assert_signed_list_parts_empty(addr: &str, bucket: &str, key: &str, upload_id: &str) {
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}");
        let signed = sign_headers("GET", &uri, addr, &[], &[]);
        let request = format!(
            "GET {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let response = send_raw_http_request(addr, &request, &[]);
        assert!(
            response.starts_with("HTTP/1.1 200"),
            "expected ListParts success, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            !response.contains("<Part>"),
            "aborted streaming UploadPart left a visible part: {response}"
        );
    }

    fn sign_post_policy_fields(
        bucket: &str,
        key: &str,
        extra_conditions: &[&str],
        extra_fields: &[(&str, &str)],
    ) -> Vec<(String, String)> {
        use base64::Engine;

        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let days = secs / 86400;
        let (year, month, day) = days_to_ymd(days);
        let time_of_day = secs % 86400;
        let hour = time_of_day / 3600;
        let minute = (time_of_day % 3600) / 60;
        let second = time_of_day % 60;
        let amz_date = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            year, month, day, hour, minute, second
        );
        let date = amz_date[..8].to_string();
        let credential = format!("{TEST_ACCESS_KEY}/{date}/us-east-1/s3/aws4_request");
        let mut conditions = vec![
            format!(r#"{{"bucket":"{bucket}"}}"#),
            format!(r#"{{"key":"{key}"}}"#),
            r#"{"x-amz-algorithm":"AWS4-HMAC-SHA256"}"#.to_string(),
            format!(r#"{{"x-amz-credential":"{credential}"}}"#),
            format!(r#"{{"x-amz-date":"{amz_date}"}}"#),
        ];
        conditions.extend(
            extra_conditions
                .iter()
                .map(|condition| (*condition).to_string()),
        );
        let policy = format!(
            r#"{{"expiration":"2099-12-31T23:59:59Z","conditions":[{}]}}"#,
            conditions.join(",")
        );
        let policy_b64 = base64::engine::general_purpose::STANDARD.encode(policy.as_bytes());
        let signing_key = derive_signing_key(
            &auth::SecretKey::new(TEST_SECRET_KEY.to_string()),
            &date,
            "us-east-1",
            "s3",
        );
        let signature =
            hex_encode(hmac_sha256(signing_key.as_ref(), policy_b64.as_bytes()).as_ref());

        let mut fields = vec![
            ("key".to_string(), key.to_string()),
            (
                "x-amz-algorithm".to_string(),
                "AWS4-HMAC-SHA256".to_string(),
            ),
            ("x-amz-credential".to_string(), credential),
            ("x-amz-date".to_string(), amz_date),
            ("policy".to_string(), policy_b64),
            ("x-amz-signature".to_string(), signature),
        ];
        fields.extend(
            extra_fields
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
        );
        fields
    }

    fn build_streaming_multipart_parts(
        fields: &[(String, String)],
        file_name: &str,
    ) -> (String, Vec<u8>, Vec<u8>) {
        let boundary = "----TestBoundary7MA4YWxkTrZu0gW";
        let mut prefix = Vec::new();

        for (name, value) in fields {
            prefix.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            prefix.extend_from_slice(
                format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n").as_bytes(),
            );
            prefix.extend_from_slice(value.as_bytes());
            prefix.extend_from_slice(b"\r\n");
        }

        prefix.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        prefix.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"file\"; filename=\"{file_name}\"\r\n")
                .as_bytes(),
        );
        prefix.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");

        let suffix = format!("\r\n--{boundary}--\r\n").into_bytes();
        (
            format!("multipart/form-data; boundary={boundary}"),
            prefix,
            suffix,
        )
    }

    #[test]
    fn streaming_put_eligible() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::PutObject { ref bucket, ref key, .. }))
            if bucket == "mybucket" && key == "mykey"
        ));
    }

    #[test]
    fn streaming_put_not_put_method() {
        let parts = make_parts(
            "POST",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn streaming_put_get_method() {
        let parts = make_parts(
            "GET",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn streaming_put_copy_source_excluded() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
                ("x-amz-copy-source", "/src-bucket/src-key"),
            ],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn streaming_put_real_sha256_routed() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey",
            &[(
                "x-amz-content-sha256",
                "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
            )],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::PutObject { ref bucket, ref key, .. }))
            if bucket == "mybucket" && key == "mykey"
        ));
    }

    #[test]
    fn streaming_put_no_sha256_header_routed() {
        let parts = make_parts("PUT", "/mybucket/mykey", &[]);
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::PutObject { ref bucket, ref key, .. }))
            if bucket == "mybucket" && key == "mykey"
        ));
    }

    #[test]
    fn parse_chunked_mode_signed_chunked() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", "100"),
            ],
        );
        let mode = parse_chunked_mode(&req).unwrap();
        assert!(matches!(mode, ChunkedMode::Signed { expected_len: 100 }));
    }

    #[test]
    fn parse_chunked_mode_signed_trailer_chunked() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                (
                    "x-amz-content-sha256",
                    "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                ),
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", "100"),
            ],
        );
        let mode = parse_chunked_mode(&req).unwrap();
        assert!(matches!(
            mode,
            ChunkedMode::SignedTrailer { expected_len: 100 }
        ));
    }

    #[test]
    fn parse_chunked_mode_unsigned_trailer_chunked() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", "100"),
            ],
        );
        let mode = parse_chunked_mode(&req).unwrap();
        assert!(matches!(
            mode,
            ChunkedMode::UnsignedTrailer { expected_len: 100 }
        ));
    }

    #[test]
    fn parse_chunked_mode_unsigned_payload_alone_rejected() {
        // STREAMING-UNSIGNED-PAYLOAD (without -TRAILER) is rejected by AWS.
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD")],
        );
        let err = parse_chunked_mode(&req).unwrap_err();
        assert!(matches!(err, ServerError::UnsupportedStreamingToken { .. }));
    }

    #[test]
    fn parse_chunked_mode_missing_content_encoding_allowed() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
                ("x-amz-decoded-content-length", "100"),
            ],
        );
        let mode = parse_chunked_mode(&req).unwrap();
        assert!(matches!(mode, ChunkedMode::Signed { expected_len: 100 }));
    }

    #[test]
    fn parse_chunked_mode_non_aws_content_encoding_allowed() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
                ("content-encoding", "gzip"),
                ("x-amz-decoded-content-length", "100"),
            ],
        );
        let mode = parse_chunked_mode(&req).unwrap();
        assert!(matches!(mode, ChunkedMode::Signed { expected_len: 100 }));
    }

    #[test]
    fn parse_chunked_mode_missing_decoded_length_rejected() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
                ("content-encoding", "aws-chunked"),
            ],
        );
        let err = parse_chunked_mode(&req).unwrap_err();
        assert!(matches!(err, ServerError::MissingContentLength));
    }

    #[test]
    fn parse_chunked_mode_decoded_length_over_object_limit_rejected() {
        let too_large = (MAX_OBJECT_SIZE + 1).to_string();
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", too_large.as_str()),
            ],
        );
        let err = parse_chunked_mode(&req).unwrap_err();
        assert!(matches!(err, ServerError::ObjectTooLarge { .. }));
    }

    #[test]
    fn streaming_put_bucket_config_excluded() {
        // PUT /<bucket>?versioning is a bucket config op, not PutObject.
        let parts = make_parts(
            "PUT",
            "/mybucket?versioning",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn streaming_put_object_retention_excluded() {
        // PUT /<bucket>/<key>?retention is an object-lock API, not PutObject.
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?retention",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn streaming_put_deep_key() {
        let parts = make_parts(
            "PUT",
            "/mybucket/path/to/deep/key.txt",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::PutObject { ref bucket, ref key, .. }))
            if bucket == "mybucket" && key == "path/to/deep/key.txt"
        ));
    }

    #[test]
    fn streaming_upload_part_routed() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=3&uploadId=abc123",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::UploadPart {
                ref bucket,
                ref key,
                ref upload_id,
                ref part_number,
                ..
            })) if bucket == "mybucket" && key == "mykey" && upload_id == "abc123" && part_number == "3"
        ));
    }

    #[test]
    fn streaming_upload_part_real_sha256_routed() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=3&uploadId=abc123",
            &[(
                "x-amz-content-sha256",
                "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
            )],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::UploadPart {
                ref bucket,
                ref key,
                ref upload_id,
                ref part_number,
            })) if bucket == "mybucket" && key == "mykey" && upload_id == "abc123" && part_number == "3"
        ));
    }

    #[test]
    fn streaming_upload_part_missing_upload_id_rejected() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=3",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(
            is_streaming_write(&parts),
            Err(ServerError::UploadPartMissingUploadId)
        ));
    }

    #[test]
    fn streaming_upload_part_invalid_upload_id_is_preserved_for_later_validation() {
        let invalid_upload_id = storage::UploadId::overlong_for_test();
        let parts = make_parts(
            "PUT",
            &format!("/mybucket/mykey?partNumber=3&uploadId={invalid_upload_id}"),
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        let result = is_streaming_write(&parts);
        assert!(matches!(
            result,
            Ok(Some(StreamingWriteOp::UploadPart {
                ref bucket,
                ref key,
                ref upload_id,
                ref part_number,
                ..
            })) if bucket == "mybucket" && key == "mykey" && upload_id == &invalid_upload_id && part_number == "3"
        ));
    }

    #[test]
    fn streaming_upload_part_invalid_part_number_is_preserved_for_target_validation() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=abc&uploadId=abc123",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(
            is_streaming_write(&parts),
            Ok(Some(StreamingWriteOp::UploadPart { part_number, .. })) if part_number == "abc"
        ));
    }

    #[test]
    fn streaming_upload_part_zero_part_number_is_preserved_for_target_validation() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=0&uploadId=abc123",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(matches!(
            is_streaming_write(&parts),
            Ok(Some(StreamingWriteOp::UploadPart { part_number, .. })) if part_number == "0"
        ));
    }

    #[test]
    fn put_multipart_upload_without_part_number_is_rejected_before_body_routing() {
        for headers in [
            vec![("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
            vec![
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
                ("x-amz-copy-source", "/src/key"),
            ],
        ] {
            let parts = make_parts("PUT", "/mybucket/mykey?uploadId=abc", headers.as_slice());
            assert!(matches!(
                is_streaming_write(&parts),
                Err(ServerError::PutMultipartUploadMethodNotAllowed)
            ));
        }
    }

    #[test]
    fn streaming_upload_part_copy_excluded() {
        let parts = make_parts(
            "PUT",
            "/mybucket/mykey?partNumber=1&uploadId=abc",
            &[
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
                ("x-amz-copy-source", "/src/key"),
            ],
        );
        assert!(matches!(is_streaming_write(&parts), Ok(None)));
    }

    #[test]
    fn post_object_detected() {
        let parts = make_parts("POST", "/mybucket", &[]);
        assert_eq!(
            post_object_bucket(&parts).as_ref().map(BucketName::as_str),
            Some("mybucket")
        );
    }

    #[test]
    fn post_delete_objects_not_detected_as_post_object() {
        let parts = make_parts("POST", "/mybucket?delete", &[]);
        assert!(post_object_bucket(&parts).is_none());
    }

    #[test]
    fn post_multipart_parser_boundary_and_header_split_across_feeds() {
        let boundary = "BoundaryX";
        let mut parser = PostMultipartParser::new(boundary);

        let c1 = b"--Bound";
        let c2 = b"aryX\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nvalue\r\n--BoundaryX\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x\"\r\nContent-Type: application/octet-stream\r\n\r";
        let c3 = b"\nhello-world\r\n--BoundaryX--\r\n";

        let ev1 = parser.feed(c1).unwrap();
        assert!(ev1.is_empty());

        let ev2 = parser.feed(c2).unwrap();
        assert_eq!(ev2.len(), 1);
        match &ev2[0] {
            PostMultipartEvent::Field { name, value } => {
                assert_eq!(name, "key");
                assert_eq!(value, "value");
            }
            _ => panic!("expected a single field event"),
        }

        let ev3 = parser.feed(c3).unwrap();
        let mut saw_start = false;
        let mut saw_end = false;
        let mut file = Vec::new();
        for ev in ev3 {
            match ev {
                PostMultipartEvent::FileStart { file_name } => {
                    saw_start = true;
                    assert_eq!(file_name.as_deref(), Some("x"));
                }
                PostMultipartEvent::FileChunk(bytes) => file.extend_from_slice(&bytes),
                PostMultipartEvent::FileEnd => saw_end = true,
                PostMultipartEvent::Field { .. } => panic!("unexpected field event"),
            }
        }
        assert!(saw_start);
        assert!(saw_end);
        assert_eq!(file, b"hello-world");
        assert!(parser.is_done());
    }

    #[test]
    fn post_multipart_parser_file_data_integrity_with_split_delimiter() {
        let boundary = "BoundaryY";
        let delimiter = format!("\r\n--{boundary}--\r\n");

        let file_data: Vec<u8> = (0_u8..=127).cycle().take(1024).collect();
        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            b"Content-Disposition: form-data; name=\"file\"; filename=\"blob.bin\"\r\n",
        );
        body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
        body.extend_from_slice(&file_data);
        body.extend_from_slice(delimiter.as_bytes());

        let marker_pos = body
            .windows(delimiter.len())
            .position(|w| w == delimiter.as_bytes())
            .unwrap();
        // Split in the middle of the final delimiter to force cross-feed detection.
        let split_at = marker_pos + 3;

        let mut parser = PostMultipartParser::new(boundary);
        let ev1 = parser.feed(&body[..split_at]).unwrap();
        let ev2 = parser.feed(&body[split_at..]).unwrap();

        let mut saw_start = false;
        let mut saw_end = false;
        let mut reconstructed = Vec::new();
        for ev in ev1.into_iter().chain(ev2) {
            match ev {
                PostMultipartEvent::FileStart { file_name } => {
                    saw_start = true;
                    assert_eq!(file_name.as_deref(), Some("blob.bin"));
                }
                PostMultipartEvent::FileChunk(bytes) => reconstructed.extend_from_slice(&bytes),
                PostMultipartEvent::FileEnd => saw_end = true,
                PostMultipartEvent::Field { .. } => panic!("unexpected field event"),
            }
        }

        assert!(saw_start);
        assert!(saw_end);
        assert_eq!(reconstructed, file_data);
        assert!(parser.is_done());
    }

    #[test]
    fn post_multipart_parser_rejects_oversized_part_headers() {
        let boundary = "BoundaryZ";
        let mut parser = PostMultipartParser::new(boundary);

        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Disposition: form-data; name=\"");
        body.extend(std::iter::repeat_n(
            b'h',
            MAX_STREAMING_POST_PART_HEADER_BYTES,
        ));

        let err = parser.feed(&body).unwrap_err();
        match err {
            ServerError::InvalidRequest { reason } => {
                assert!(reason.contains("multipart part headers exceed maximum size"));
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    #[test]
    fn post_multipart_parser_rejects_oversized_non_file_field_without_boundary() {
        let boundary = "BoundaryField";
        let mut parser = PostMultipartParser::new(boundary);

        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Disposition: form-data; name=\"x-amz-date\"\r\n\r\n");
        body.extend(std::iter::repeat_n(
            b'0',
            MAX_STREAMING_POST_DATE_FIELD_BYTES + parser.delimiter.len(),
        ));

        let err = parser.feed(&body).unwrap_err();
        match err {
            ServerError::InvalidRequest { reason } => {
                assert!(reason.contains("multipart form field 'x-amz-date' exceeds maximum size"));
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    #[test]
    fn fuzz_post_multipart_parser_rejects_missing_final_boundary() {
        let boundary = "BoundaryEOF";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"blob.bin\"\r\nContent-Type: application/octet-stream\r\n\r\nhello world"
        );

        let err = fuzz_post_multipart_parser(boundary, body.as_bytes(), &[3, 1, 4, 1]).unwrap_err();
        assert!(matches!(err, ServerError::IncompleteBody));
    }

    #[test]
    fn fuzz_post_multipart_parser_rejects_missing_file_field() {
        let boundary = "BoundaryNoFile";
        let body = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nobject-key\r\n--{boundary}--"
        );

        let err = fuzz_post_multipart_parser(boundary, body.as_bytes(), &[2, 7, 1]).unwrap_err();
        assert!(matches!(
            err,
            ServerError::InvalidRequest { reason } if reason == "missing file field in multipart form"
        ));
    }

    #[test]
    fn streaming_post_field_budget_rejects_metadata_over_limit() {
        let mut budget = StreamingPostFieldBudget::default();
        let name = "x-amz-meta-limit";
        let value = "m".repeat(USER_METADATA_SIZE_LIMIT - name.len());

        budget.record(name, &value).unwrap();

        let err = budget.record(name, "x").unwrap_err();
        assert!(matches!(
            err,
            ServerError::MetadataTooLargeDetailed {
                max_size_allowed: USER_METADATA_SIZE_LIMIT,
                ..
            }
        ));
    }

    #[test]
    fn streaming_post_field_budget_rejects_total_non_file_bytes_over_limit() {
        let mut budget = StreamingPostFieldBudget::default();
        let value = "r".repeat(MAX_STREAMING_POST_DEFAULT_FIELD_BYTES);
        let field_bytes = "redirect".len() + value.len();
        while budget.total_bytes + field_bytes <= MAX_STREAMING_POST_NON_FILE_FORM_BYTES {
            budget.record("redirect", &value).unwrap();
        }

        let overflow = "o".repeat(MAX_STREAMING_POST_NON_FILE_FORM_BYTES - budget.total_bytes + 1);
        let err = budget.record("redirect", &overflow).unwrap_err();
        match err {
            ServerError::InvalidRequest { reason } => {
                assert!(reason.contains("multipart form fields exceed maximum total size"));
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    // ── Regression tests for P0–P2 security fixes ────────────────────

    #[test]
    fn extract_checksum_trailers_rejects_duplicates() {
        // P0: Duplicate trailer names must be rejected to prevent bypass.
        let trailers = vec![
            ("x-amz-checksum-crc32".to_string(), "AAAAAA==".to_string()),
            ("x-amz-checksum-crc32".to_string(), "BBBBBB==".to_string()),
        ];
        let err = extract_checksum_trailers(&trailers).unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn extract_checksum_trailers_rejects_mixed_case_duplicates() {
        // P0: Case-insensitive dedup — mixed-case duplicates are rejected.
        let trailers = vec![
            ("x-amz-checksum-crc32".to_string(), "AAAAAA==".to_string()),
            ("X-Amz-Checksum-CRC32".to_string(), "BBBBBB==".to_string()),
        ];
        let err = extract_checksum_trailers(&trailers).unwrap_err();
        assert!(matches!(err, ServerError::InvalidRequest { .. }));
    }

    #[test]
    fn extract_checksum_trailers_ignores_non_checksum() {
        // Non-checksum trailers and excluded names are not extracted.
        let trailers = vec![
            ("x-amz-checksum-algorithm".to_string(), "CRC32".to_string()),
            ("x-amz-checksum-type".to_string(), "FULL_OBJECT".to_string()),
            ("x-amz-request-id".to_string(), "abc".to_string()),
            ("x-amz-checksum-sha256".to_string(), "dGVzdA==".to_string()),
        ];
        let result = extract_checksum_trailers(&trailers).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "x-amz-checksum-sha256");
    }

    #[test]
    fn trailing_hasher_case_insensitive() {
        // P1: Header name matching must be case-insensitive.
        assert!(TrailingChecksumHasher::from_trailer_header("X-Amz-Checksum-CRC32").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc32").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("X-AMZ-CHECKSUM-CRC32C").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("X-Amz-Checksum-Sha256").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha1").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("X-AMZ-CHECKSUM-CRC64NVME").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("x-amz-checksum-md5").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("X-Amz-Checksum-XXHash64").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("x-amz-checksum-xxhash3").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("X-Amz-Checksum-XXHash128").is_some());
        assert!(TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha512").is_some());
    }

    #[test]
    fn trailing_hasher_from_request_csv() {
        // P1: x-amz-trailer can be comma-separated; first recognized name wins.
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-trailer", "x-amz-checksum-type, x-amz-checksum-crc32")],
        );
        let hasher = trailing_hasher_from_request(&req);
        assert!(hasher.is_some());
        // Verify it's a CRC32 hasher by finalizing empty data.
        let cksum = hasher.unwrap().finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Crc32);
    }

    #[test]
    fn trailing_hasher_from_request_single() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-trailer", "x-amz-checksum-sha256")],
        );
        let hasher = trailing_hasher_from_request(&req);
        assert!(hasher.is_some());
        let cksum = hasher.unwrap().finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha256);
    }

    #[test]
    fn trailing_hasher_from_request_none_when_no_header() {
        let req = make_s3req("PUT", "/mybucket/mykey", &[]);
        assert!(trailing_hasher_from_request(&req).is_none());
    }

    #[test]
    fn claimed_payload_sha256_from_request_recognizes_fixed_hash() {
        let fixed = "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890";
        let req = make_s3req("PUT", "/mybucket/mykey", &[("x-amz-content-sha256", fixed)]);
        assert_eq!(
            claimed_payload_sha256_from_request(&req).as_deref(),
            Some(fixed)
        );
    }

    #[test]
    fn claimed_payload_sha256_from_request_ignores_sentinel_values() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "UNSIGNED-PAYLOAD")],
        );
        assert!(claimed_payload_sha256_from_request(&req).is_none());

        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")],
        );
        assert!(claimed_payload_sha256_from_request(&req).is_none());
    }

    #[test]
    fn crc32c_streaming_matches_canonical() {
        // P1: Incremental CRC32C must match checksum::crc32c::checksum().
        let data = b"123456789";
        let expected = checksum::crc32c::checksum(data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc32c").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Crc32c);
        assert_eq!(
            u32::from_be_bytes(cksum.bytes().try_into().unwrap()),
            expected,
            "streaming CRC32C mismatch for b\"123456789\""
        );
    }

    #[test]
    fn crc32c_streaming_incremental_matches_canonical() {
        // P1: Multi-chunk incremental CRC32C must also match.
        let data = b"hello world!";
        let expected = checksum::crc32c::checksum(data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc32c").unwrap();
        hasher.update(b"hello ");
        hasher.update(b"world!");
        let cksum = hasher.finalize_raw();
        assert_eq!(
            u32::from_be_bytes(cksum.bytes().try_into().unwrap()),
            expected,
            "incremental streaming CRC32C mismatch"
        );
    }

    #[test]
    fn crc32c_streaming_empty_matches_canonical() {
        let expected = checksum::crc32c::checksum(b"");
        let hasher = TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc32c").unwrap();
        let cksum = hasher.finalize_raw();
        assert_eq!(
            u32::from_be_bytes(cksum.bytes().try_into().unwrap()),
            expected
        );
    }

    #[test]
    fn crc32_streaming_matches_canonical() {
        // Sanity check: CRC32 streaming also matches.
        let data = b"123456789";
        let expected = checksum::crc32::checksum(data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc32").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Crc32);
        assert_eq!(
            u32::from_be_bytes(cksum.bytes().try_into().unwrap()),
            expected
        );
    }

    #[test]
    fn crc64_streaming_matches_canonical() {
        let data = b"123456789";
        let expected = checksum::crc64::checksum(data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-crc64nvme").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Crc64nvme);
        assert_eq!(
            u64::from_be_bytes(cksum.bytes().try_into().unwrap()),
            expected
        );
    }

    #[test]
    fn sha256_streaming_matches_canonical() {
        let data = b"123456789";
        let expected = ring::digest::digest(&ring::digest::SHA256, data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha256").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha256);
        assert_eq!(cksum.bytes(), expected.as_ref());
    }

    #[test]
    fn sha1_streaming_matches_canonical() {
        let data = b"123456789";
        let expected = ring::digest::digest(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY, data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha1").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha1);
        assert_eq!(cksum.bytes(), expected.as_ref());
    }

    #[test]
    fn sha512_streaming_matches_shared_checksum() {
        let data = b"123456789";
        let expected = checksum::compute_checksum(ChecksumAlgorithm::Sha512, data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha512").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha512);
        assert_eq!(cksum.bytes(), expected.bytes());
    }

    #[test]
    fn xxhash3_streaming_matches_shared_checksum() {
        let data = b"123456789";
        let expected = checksum::compute_checksum(ChecksumAlgorithm::XxHash3, data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-xxhash3").unwrap();
        hasher.update(data);
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::XxHash3);
        assert_eq!(cksum.bytes(), expected.bytes());
    }

    #[test]
    fn sha256_streaming_incremental_matches_canonical() {
        let data = b"hello world!";
        let expected = ring::digest::digest(&ring::digest::SHA256, data);

        let mut hasher =
            TrailingChecksumHasher::from_trailer_header("x-amz-checksum-sha256").unwrap();
        hasher.update(b"hello ");
        hasher.update(b"world!");
        let cksum = hasher.finalize_raw();
        assert_eq!(cksum.bytes(), expected.as_ref());
    }

    // ── Inline checksum hasher tests ─────────────────────────────────

    #[test]
    fn inline_checksum_hasher_picks_up_crc32_header() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-checksum-crc32", "AAAAAA==")],
        );
        let result = inline_checksum_hasher_from_request(&req);
        assert!(result.is_some());
        let (h, claimed) = result.unwrap();
        assert_eq!(claimed, "AAAAAA==");
        let cksum = h.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Crc32);
    }

    #[test]
    fn inline_checksum_hasher_none_when_no_checksum() {
        let req = make_s3req("PUT", "/mybucket/mykey", &[]);
        assert!(inline_checksum_hasher_from_request(&req).is_none());
    }

    #[test]
    fn inline_checksum_hasher_picks_sha256() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-checksum-sha256", "dGVzdA==")],
        );
        let result = inline_checksum_hasher_from_request(&req);
        assert!(result.is_some());
        let (h, claimed) = result.unwrap();
        assert_eq!(claimed, "dGVzdA==");
        let cksum = h.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha256);
    }

    #[test]
    fn inline_checksum_hasher_picks_sha512() {
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-checksum-sha512", "dGVzdA==")],
        );
        let result = inline_checksum_hasher_from_request(&req);
        assert!(result.is_some());
        let (h, claimed) = result.unwrap();
        assert_eq!(claimed, "dGVzdA==");
        let cksum = h.finalize_raw();
        assert_eq!(cksum.algorithm(), ChecksumAlgorithm::Sha512);
    }

    #[test]
    fn inline_checksum_hasher_not_triggered_by_non_checksum_headers() {
        // x-amz-checksum-algorithm is not a checksum value header.
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[("x-amz-checksum-algorithm", "CRC32")],
        );
        assert!(inline_checksum_hasher_from_request(&req).is_none());
    }

    #[test]
    fn streaming_post_field_value_limit_covers_new_checksums() {
        assert_eq!(
            streaming_post_field_value_limit("x-amz-checksum-sha512"),
            MAX_STREAMING_POST_CHECKSUM_FIELD_BYTES
        );
        assert_eq!(
            streaming_post_field_value_limit("X-Amz-Checksum-XXHash128"),
            MAX_STREAMING_POST_CHECKSUM_FIELD_BYTES
        );
    }

    #[test]
    fn streaming_upload_part_bad_checksum_aborts_session() {
        use storage::test_support::StorageClusterFailureTestSupport as _;
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let aborts = frontend.test_storage_cluster.test_fail_retained_stream_abort_with_contention_for_attempts(0);
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        runtime.block_on(async {
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = b"part-data";
        let uri = format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}");
        let checksum = "AAAAAA==";
        let signed = sign_headers(
            "PUT",
            &uri,
            &addr,
            body,
            &[("x-amz-checksum-crc32", checksum)],
        );

        let mut stream = StdTcpStream::connect(&addr).unwrap();
        let request = format!(
            "PUT {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
x-amz-checksum-crc32: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            checksum,
            body.len()
        );
        stream.write_all(request.as_bytes()).unwrap();
        stream.write_all(body).unwrap();

        let response = read_http_response(&mut stream, Duration::from_secs(5));
        assert!(
            response.starts_with("HTTP/1.1 400"),
            "expected 400 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>BadDigest</Code>"),
            "expected BadDigest body, got: {response}"
        );
        });
        // Join Drop's blocking work before asserting no duplicate attempt.
        drop(runtime);
        assert_eq!(aborts.invocation_count(), 1);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming session leaked after UploadPart bad checksum"
        );
    }

    #[test]
    fn streaming_upload_part_ingest_append_error_aborts_once() {
        use storage::test_support::StorageClusterFailureTestSupport as _;
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let cluster = &frontend.test_storage_cluster;
        let aborts = cluster.test_fail_retained_stream_abort_with_contention_for_attempts(0);
        let writes = storage::test_support::install_payload_shard_write_attempt_hook(
            cluster,
            Arc::new(|_| Err(storage::test_support::payload_shard_write_retryable_convergence_failure())),
        );
        let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
            tokio::task::spawn_blocking(move || {
                // Exactly one full segment takes the in-body ingest append,
                // not the tail flush or terminal finalizer.
                let body = vec![b'p'; crate::coordinator::INTERNAL_SEGMENT_SIZE];
                let uri = format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}");
                let signed = sign_headers("PUT", &uri, &addr, &body, &[]);
                let request = format!(
                    "PUT {uri} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len(),
                );
                let response = send_raw_http_request(&addr, &request, &body);
                assert!(response.starts_with("HTTP/1.1 503"), "{response}");
                assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
            }).await.unwrap();
        });
        drop(runtime);
        assert_eq!(writes.finish().count(), 1, "must reach the ingest shard write");
        assert_eq!(aborts.invocation_count(), 1);
        assert_eq!(storage::test_support::stream_upload_session_count(cluster).unwrap(), 0);
    }

    #[test]
    fn streaming_upload_part_finalization_has_one_cleanup_owner() {
        use base64::Engine as _;
        use storage::test_support::StorageClusterFailureTestSupport as _;

        for case in ["confirmed", "rejected", "recovery-owned", "owned-unwind"] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let upload_id = create_test_bucket_and_upload_with_checksum(
                &frontend, "mybucket", "mykey",
                (case == "rejected").then(|| checksum::MultipartChecksumConfig::new(checksum::ChecksumAlgorithm::Crc32, None).unwrap()),
            );
            let cluster = Arc::clone(&frontend.test_storage_cluster);
            let abort_calls = cluster.test_fail_retained_stream_abort_with_contention_for_attempts(0);
            let invoked = Arc::new(std::sync::Mutex::new(None));
            let observed = Arc::clone(&invoked);
            let fail: TestPartFinalizeHandoff = Arc::new(move |ctx: &crate::http::StreamingPartContext| {
                let mut observed = observed.lock().unwrap();
                assert!(observed.replace(ctx.session_id().clone()).is_none());
                drop(observed);
                match case {
                    "recovery-owned" => ServerError::SlowDown,
                    "owned-unwind" => panic!("injected unwind after cleanup handoff"),
                    _ => unreachable!(),
                }
            });
            let (handoff, expected_status, expected_code, abort_count) = match case {
                "confirmed" => (None, "200", None, 0),
                "rejected" => (None, "400", Some("InvalidRequest"), 1),
                "recovery-owned" => (
                    Some(fail),
                    "503",
                    Some("SlowDown"),
                    0,
                ),
                "owned-unwind" => (
                    Some(fail),
                    "500",
                    Some("InternalError"),
                    0,
                ),
                _ => unreachable!(),
            };
            Arc::get_mut(&mut frontend).unwrap().test_part_finalize_handoff = handoff;
            let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
            runtime.block_on(async {
                let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
                tokio::task::spawn_blocking(move || {
                    let body = b"staged UploadPart bytes";
                    let uri = format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}");
                    // The body checksum is correct. The coordinator rejects the
                    // mismatch with the algorithm selected for the MPU.
                    let claim = base64::engine::general_purpose::STANDARD.encode(checksum::crc32c::checksum(body).to_be_bytes());
                    let headers = [("x-amz-checksum-crc32c", claim.as_str())];
                    let extra = if case == "rejected" { &headers[..] } else { &[] };
                    let signed = sign_headers("PUT", &uri, &addr, body, extra);
                    let checksum_header = if case == "rejected" { format!("x-amz-checksum-crc32c: {claim}\r\n") } else { String::new() };
                    let request = format!(
                        "PUT {uri} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{checksum_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
                        signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len(),
                    );
                    let response = send_raw_http_request(&addr, &request, body);
                    assert!(response.starts_with(&format!("HTTP/1.1 {expected_status}")), "{case}: {response}");
                    if let Some(code) = expected_code {
                        assert!(response.contains(&format!("<Code>{code}</Code>")), "{case}: {response}");
                        if case == "rejected" {
                            assert!(response.contains("checksum algorithm mismatch: upload configured with CRC32 but part sent CRC32C"), "{response}");
                        }
                    } else {
                        assert!(response.to_ascii_lowercase().contains("\r\netag: "), "{response}");
                        let uri = format!("/mybucket/mykey?uploadId={upload_id}");
                        let signed = sign_headers("GET", &uri, &addr, b"", &[]);
                        let request = format!(
                            "GET {uri} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n",
                            signed.authorization, signed.amz_date, signed.amz_content_sha256,
                        );
                        let listed = send_raw_http_request(&addr, &request, b"");
                        assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
                        assert!(listed.contains("<PartNumber>1</PartNumber>"), "{listed}");
                    }
                }).await.unwrap();
            });
            // Join detached blocking cleanup from request Drop before
            // checking that it did not attempt the same cleanup again.
            drop(runtime);
            assert_eq!(abort_calls.invocation_count(), abort_count, "{case}");
            let observed = invoked.lock().unwrap();
            assert_eq!(observed.is_none(), matches!(case, "confirmed" | "rejected"));
            let bucket = storage::BucketName::try_from("mybucket").unwrap();
            let key = storage::ObjectKey::try_from("mykey").unwrap();
            let sessions = storage::test_support::stream_upload_session_ids_for_object(&cluster, &bucket, &key).unwrap();
            if matches!(case, "recovery-owned" | "owned-unwind") {
                let session_id = observed.as_ref().unwrap();
                assert_eq!(&sessions, std::slice::from_ref(session_id));
                assert!(!cluster.test_capture_stream_upload_payload(&bucket, &key, session_id).unwrap().is_empty());
            } else {
                assert!(sessions.is_empty(), "{case}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_preflight_stop_retains_parked_owner_after_request_drop() {
        tokio::task::spawn_blocking(|| {
            for stage in ["append", "eof", "body drop"] {
                let tmp = test_util::tempdir();
                let foreign_dir = test_util::tempdir();
                let bucket = storage::BucketName::try_from("retained-stop-part").unwrap();
                let key = storage::ObjectKey::try_from("key").unwrap();
                let provider = test_managed_key_provider();
                let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
                    .unwrap().encryption().clone();
                let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
                    tmp.path(), &bucket, &key, storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY), encryption,
                ).unwrap();
                let cohort = Arc::new(cohort);
                let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
                let mut frontend = setup_frontend_with_storage_handle_and_key_provider(
                    cohort.route_handle().clone(), provider,
                );
                Arc::get_mut(&mut frontend).unwrap().test_retained_upload_part_fixture =
                    Some(Arc::clone(&fixture));
                let foreign = setup_frontend(foreign_dir.path());
                let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
                let signed = sign_headers("PUT", &uri, "localhost", b"", &[]);
                let request = make_s3req("PUT", &uri, &[
                    ("host", "localhost"),
                    ("authorization", &signed.authorization),
                    ("x-amz-date", &signed.amz_date),
                    ("x-amz-content-sha256", &signed.amz_content_sha256),
                ]);
                let ctx = frontend.prepare_streaming_part(
                    &request, bucket.as_str(), key.as_str(), upload.as_str(), "1",
                ).unwrap();
                assert!(ctx.backend.legacy_cleanup().is_none());
                let data = b"confirmed first segment";
                frontend.streaming_append_part_segment(&ctx, 0, data).unwrap();
                let session = ctx.session_id().clone();
                let error = match stage {
                    "append" => Some(foreign.streaming_append_part_segment(&ctx, 1, b"not staged").unwrap_err()),
                    "eof" => Some(foreign.finalize_streaming_part(
                        &ctx, checksum::crc64::checksum(data), data.len() as u64, &[], None,
                    ).err().expect("crossed EOF admission must fail")),
                    _ => None,
                };
                if let Some(error) = error {
                    // A crossed route is a retryable-convergence failure at
                    // the coordinator boundary, even though this stopped
                    // fixture holder deliberately offers no retry authority.
                    assert!(matches!(error, ServerError::SlowDown), "{stage}: {error:?}");
                    assert_eq!(fixture.stopped.lock().unwrap().len(), 1, "{stage} must transfer before returning");
                }
                frontend.abort_streaming_part(&ctx);
                drop(ctx);
                let stopped = fixture.stopped.lock().unwrap();
                let [owner] = stopped.as_slice() else { panic!("expected exactly one stopped owner"); };
                assert_eq!(owner.next_segment(), (&session, 1));
                drop(stopped);
                drop(frontend);
                Arc::try_unwrap(cohort).ok().expect("worker released fixture")
                    .finish_with_stopped_part(&session, 1, data.len() as u64, checksum::crc64::checksum(data))
                    .expect("exact stopped session must retain only its first append on every replica");
            }
        }).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stop_keeps_first_append() {
        use base64::Engine;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let first = vec![b'a'; crate::coordinator::INTERNAL_SEGMENT_SIZE];
        let tail = b"not published";
        let first_crc = checksum::crc64::checksum(&first);
        let mut total_crc = checksum::ChecksumHasher::new(checksum::ChecksumAlgorithm::Crc32c);
        total_crc.update(&first);
        total_crc.update(tail);
        let raw = total_crc.finalize();

        for fault in ["terminal signature", "checksum", "disconnect"] {
            let tmp = test_util::tempdir();
            let bucket = storage::BucketName::try_from("retained-signed-stop").unwrap();
            let key = storage::ObjectKey::try_from("parked-segment").unwrap();
            let provider = test_managed_key_provider();
            let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
                .unwrap().encryption().clone();
            let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
                tmp.path(), &bucket, &key, storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY), encryption,
            ).unwrap();
            let cohort = Arc::new(cohort);
            let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
            let mut frontend = setup_frontend_with_storage_handle_and_key_provider(
                cohort.route_handle().clone(), provider,
            );
            Arc::get_mut(&mut frontend).unwrap().test_retained_upload_part_fixture =
                Some(Arc::clone(&fixture));
            let (addr, guard) = start_test_server(frontend).await;

            let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
            let length = first.len() + tail.len();
            let mut claim = raw.bytes().to_vec();
            if fault == "checksum" {
                claim[0] ^= 1;
            }
            let checksum = base64::engine::general_purpose::STANDARD.encode(claim);
            let signed = sign_streaming_headers(
                "PUT", &uri, &addr, length, &[("x-amz-checksum-crc32c", &checksum)],
            );
            let mut wire = build_signed_chunked_chunks(&signed, &[&first, tail]);
            if fault == "terminal signature" {
                let end = wire.len() - 5;
                assert!(wire[end].is_ascii_hexdigit());
                wire[end] = if wire[end] == b'0' { b'1' } else { b'0' };
            }
            let first_line = wire.windows(2).position(|part| part == b"\r\n").unwrap();
            let first_frame_end = first_line + 2 + first.len() + 2;
            let request = format!(
                "PUT {uri} HTTP/1.1\r\n\
                 Host: {addr}\r\n\
                 Authorization: {}\r\n\
                 x-amz-date: {}\r\n\
                 x-amz-content-sha256: {}\r\n\
                 content-encoding: aws-chunked\r\n\
                 x-amz-decoded-content-length: {length}\r\n\
                 x-amz-checksum-crc32c: {checksum}\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256, wire.len(),
            );

            let timeout = Duration::from_secs(15);
            let mut socket = tokio::net::TcpStream::connect(&addr).await.unwrap();
            tokio::time::timeout(timeout, async {
                socket.write_all(request.as_bytes()).await.unwrap();
                socket.write_all(&wire[..first_frame_end]).await.unwrap();
                // Do not send the failure until a worker has confirmed the
                // first append and parked it. Network frame boundaries are
                // unrelated to aws-chunked records and cannot prove this.
                fixture.first_parked.notified().await;
            }).await.unwrap_or_else(|_| panic!("{fault}: first append did not park"));
            assert!(fixture.stopped.lock().unwrap().is_empty(), "{fault}");

            if fault == "disconnect" {
                drop(socket);
            } else {
                let mut response = Vec::new();
                tokio::time::timeout(timeout, async {
                    socket.write_all(&wire[first_frame_end..]).await.unwrap();
                    socket.read_to_end(&mut response).await.unwrap();
                }).await.unwrap_or_else(|_| panic!("{fault}: response did not complete"));
                let response = std::str::from_utf8(&response).unwrap();
                let (status, code) = if fault == "terminal signature" {
                    ("HTTP/1.1 403", "<Code>SignatureDoesNotMatch</Code>")
                } else {
                    ("HTTP/1.1 400", "<Code>BadDigest</Code>")
                };
                assert!(response.starts_with(status), "{fault}: {response}");
                assert!(response.contains(code), "{fault}: {response}");
            }
            tokio::time::timeout(timeout, fixture.stopped_ready.notified())
                .await.unwrap_or_else(|_| panic!("{fault}: request did not stop with parked custody"));
            let session = {
                let stopped = fixture.stopped.lock().unwrap();
                let [owner] = stopped.as_slice() else { panic!("{fault}: expected one stopped owner"); };
                let (session, index) = owner.next_segment();
                assert_eq!(index, 1, "{fault}: the tail must not append");
                session.clone()
            };
            drop(guard);
            let cohort = Arc::try_unwrap(cohort).ok().expect("body worker released the fixture");
            let first_size = first.len() as u64;
            tokio::task::spawn_blocking(move || {
                cohort.finish_with_stopped_part(&session, 1, first_size, first_crc)
            }).await.unwrap().unwrap_or_else(|error| panic!("{fault}: {error}"));
        }
    }

    enum LostRetainedUploadPartReply {
        Install,
        Publication,
        WitnessApply,
        PrimaryApply,
        CreationRelease,
        Retirement,
        FirstAppendAckExhausted,
        FirstAppendInstall,
        FirstAppendPublication,
        FirstAppendWitnessApply,
        FirstAppendPrimaryApply,
        FirstAppendRetirement,
        PartEofInstall,
        PartEofPublication,
        PartEofWitnessApply,
        PartEofPrimaryApply,
        PartEofRelease,
        PartEofRetirement,
        PartEofSectionRelease,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_introduction_install_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::Install).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_introduction_publication_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::Publication).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_introduction_witness_apply_replies() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::WitnessApply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_introduction_primary_apply_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::PrimaryApply,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_creation_release_replies() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::CreationRelease,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_introduction_retirement_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::Retirement,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_first_append_install_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::FirstAppendInstall,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_first_append_publication_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::FirstAppendPublication,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_first_append_witness_replies() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::FirstAppendWitnessApply,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_first_append_primary_apply_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::FirstAppendPrimaryApply,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_first_append_retirement_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::FirstAppendRetirement,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_install_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::PartEofInstall,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_publication_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::PartEofPublication,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_witness_replies() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::PartEofWitnessApply,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_primary_apply_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(
            LostRetainedUploadPartReply::PartEofPrimaryApply,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_release_replies() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::PartEofRelease).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_eof_retirement_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::PartEofRetirement).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_succeeds_on_lost_eof_section_release_reply() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::PartEofSectionRelease).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_when_first_append_ack_retries_exhaust() {
        assert_retained_upload_part_signed_socket_lost_reply(LostRetainedUploadPartReply::FirstAppendAckExhausted).await;
    }

    async fn assert_retained_upload_part_signed_socket_lost_reply(
        lost_reply: LostRetainedUploadPartReply,
    ) {
        const DATA: &[u8] = b"authenticated first segment";
        let tmp = test_util::tempdir();
        let bucket = storage::BucketName::try_from("retained-intro-reply-loss").unwrap();
        let key = storage::ObjectKey::try_from("unconfirmed-session").unwrap();
        let provider = test_managed_key_provider();
        let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
            .unwrap()
            .encryption()
            .clone();
        let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
            tmp.path(),
            &bucket,
            &key,
            storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY),
            encryption,
        )
        .unwrap();
        use LostRetainedUploadPartReply as Reply;
        match lost_reply {
            Reply::Install => cohort.lose_next_introduction_install_reply(),
            Reply::Publication => cohort.lose_next_introduction_publication_marker_reply(),
            Reply::WitnessApply => cohort.lose_introduction_witness_apply_replies(),
            Reply::PrimaryApply => cohort.lose_introduction_primary_apply_reply(),
            Reply::CreationRelease => cohort.lose_introduction_creation_release_replies(),
            Reply::Retirement => cohort.lose_introduction_retirement_reply(),
            Reply::FirstAppendAckExhausted => cohort.lose_first_append_ack_and_retry_replies(),
            Reply::FirstAppendInstall => cohort.lose_first_append_install_reply(),
            Reply::FirstAppendPublication => cohort.lose_first_append_publication_reply(),
            Reply::FirstAppendWitnessApply => cohort.lose_first_append_witness_apply_replies(),
            Reply::FirstAppendPrimaryApply => cohort.lose_first_append_primary_apply_reply(),
            Reply::FirstAppendRetirement => cohort.lose_first_append_retirement_reply(),
            Reply::PartEofInstall => cohort.lose_part_eof_install_reply(),
            Reply::PartEofPublication => cohort.lose_part_eof_publication_reply(),
            Reply::PartEofWitnessApply => cohort.lose_part_eof_witness_apply_replies(),
            Reply::PartEofPrimaryApply => cohort.lose_part_eof_primary_apply_reply(),
            Reply::PartEofRelease => cohort.lose_part_eof_release_replies(),
            Reply::PartEofRetirement => cohort.lose_part_eof_retirement_reply(),
            Reply::PartEofSectionRelease => cohort.lose_part_eof_section_release_reply(),
        }
        let cohort = Arc::new(cohort);
        let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
        let mut frontend = setup_frontend_with_storage_handle_and_key_provider(
            cohort.route_handle().clone(),
            provider,
        );
        Arc::get_mut(&mut frontend).unwrap().test_retained_upload_part_fixture =
            Some(Arc::clone(&fixture));
        let (addr, guard) = start_test_server(frontend).await;

        let expect_success = matches!(lost_reply, Reply::PartEofSectionRelease);
        tokio::task::spawn_blocking(move || {
            let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
            let data = DATA;
            let signed = sign_streaming_headers("PUT", &uri, &addr, data.len(), &[]);
            let wire = build_signed_chunked_chunks(&signed, &[data]);
            let request = format!(
                "PUT {uri} HTTP/1.1\r\n\
                 Host: {addr}\r\n\
                 Authorization: {}\r\n\
                 x-amz-date: {}\r\n\
                 x-amz-content-sha256: {}\r\n\
                 content-encoding: aws-chunked\r\n\
                 x-amz-decoded-content-length: {}\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256, data.len(), wire.len(),
            );
            let response = send_raw_http_request(&addr, &request, &wire);
            if expect_success {
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                let header = |name: &str| {
                    response.lines().filter_map(|line| line.split_once(':'))
                        .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then(|| value.trim()))
                };
                let crc = checksum::crc64::checksum(data);
                assert_eq!(header("etag"), Some(server_core::etag::format_etag(crc).as_str()));
                assert_eq!(header("x-amz-server-side-encryption"), Some("AES256"));
            } else {
                // The assertion adapter's error mapping is fixture-only.
                assert!(response.starts_with("HTTP/1.1 500"), "{response}");
                assert!(response.contains("<Code>InternalError</Code>"), "{response}");
            }
        })
        .await
        .unwrap();
        // No uncertain introduction or first append may reach the parked/abort path.
        assert!(fixture.stopped.lock().unwrap().is_empty());
        drop(guard);
        let cohort = Arc::try_unwrap(cohort)
            .ok()
            .expect("body worker released the fixture");
        tokio::task::spawn_blocking(move || match lost_reply {
            Reply::Install => cohort.finish_with_unconfirmed_introduction(1),
            Reply::Publication => cohort.finish_with_unconfirmed_introduction_publication(1),
            Reply::WitnessApply => cohort.finish_with_unconfirmed_introduction_witness_apply(1),
            Reply::PrimaryApply => cohort.finish_with_unconfirmed_introduction_primary_apply(1),
            Reply::CreationRelease => cohort.finish_with_unconfirmed_introduction_creation_release(1),
            Reply::Retirement => cohort.finish_with_unconfirmed_introduction_retirement(1),
            Reply::FirstAppendAckExhausted => cohort.finish_with_exhausted_first_append_ack(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::FirstAppendInstall => cohort.finish_with_unconfirmed_first_append(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::FirstAppendPublication => cohort.finish_with_unconfirmed_first_append_publication(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::FirstAppendWitnessApply => cohort.finish_with_unconfirmed_first_append_witness_apply(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::FirstAppendPrimaryApply => cohort.finish_with_unconfirmed_first_append_primary_apply(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::FirstAppendRetirement => cohort.finish_with_unconfirmed_first_append_retirement(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofInstall => cohort.finish_with_unconfirmed_part_eof_install(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofPublication => cohort.finish_with_unconfirmed_part_eof_publication(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofWitnessApply => cohort.finish_with_unconfirmed_part_eof_witness_apply(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofPrimaryApply => cohort.finish_with_unconfirmed_part_eof_primary_apply(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofRelease => cohort.finish_with_unconfirmed_part_eof_release(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofRetirement => cohort.finish_with_unconfirmed_part_eof_retirement(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
            Reply::PartEofSectionRelease => cohort.finish_with_lost_part_eof_section_release_reply(
                1, DATA.len() as u64, checksum::crc64::checksum(DATA),
            ),
        })
        .await
        .unwrap()
        .expect("exact retained custody at the lost reply");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_publishes_two_segments() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::None).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_retries_first_append_ack_without_rewriting_shards() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::Recoverable(0)).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_retries_tail_ack_without_replaying_first_append() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::Recoverable(1)).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_when_tail_ack_retries_exhaust() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::ExhaustedTail).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_tail_install_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::TailInstallReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_tail_publication_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::TailPublicationReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_tail_witness_replies() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::TailWitnessReplies).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_tail_primary_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::TailPrimaryReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_tail_retirement_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::TailRetirementReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_install_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofInstallReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_publication_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofPublicationReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_witness_replies() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofWitnessReplies).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_primary_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofPrimaryReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_release_replies() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofReleaseReplies).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_stops_on_lost_two_segment_eof_retirement_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofRetirementReply).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_succeeds_on_lost_two_segment_eof_section_release_reply() {
        assert_retained_upload_part_signed_two_segments(TwoSegmentAckFault::EofSectionReleaseReply).await;
    }

    #[derive(Clone, Copy)]
    enum TwoSegmentAckFault {
        None,
        Recoverable(usize),
        ExhaustedTail,
        TailInstallReply,
        TailPublicationReply,
        TailWitnessReplies,
        TailPrimaryReply,
        TailRetirementReply,
        EofInstallReply,
        EofPublicationReply,
        EofWitnessReplies,
        EofPrimaryReply,
        EofReleaseReplies,
        EofRetirementReply,
        EofSectionReleaseReply,
    }

    async fn assert_retained_upload_part_signed_two_segments(fault: TwoSegmentAckFault) {
        use base64::Engine;

        let tmp = test_util::tempdir();
        let bucket = storage::BucketName::try_from("retained-signed-part").unwrap();
        let key = storage::ObjectKey::try_from("two-segments").unwrap();
        let provider = test_managed_key_provider();
        let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
            .unwrap().encryption().clone();
        let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
            tmp.path(), &bucket, &key, storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY), encryption,
        ).unwrap();
        match fault {
            TwoSegmentAckFault::None => {}
            TwoSegmentAckFault::Recoverable(segment_index) => cohort.lose_append_ack_reply(segment_index),
            TwoSegmentAckFault::ExhaustedTail => cohort.lose_tail_append_ack_and_retry_replies(),
            TwoSegmentAckFault::TailInstallReply => cohort.lose_tail_append_install_reply(),
            TwoSegmentAckFault::TailPublicationReply => cohort.lose_tail_append_publication_reply(),
            TwoSegmentAckFault::TailWitnessReplies => cohort.lose_tail_append_witness_apply_replies(),
            TwoSegmentAckFault::TailPrimaryReply => cohort.lose_tail_append_primary_apply_reply(),
            TwoSegmentAckFault::TailRetirementReply => cohort.lose_tail_append_retirement_reply(),
            TwoSegmentAckFault::EofInstallReply => cohort.lose_part_eof_install_reply(),
            TwoSegmentAckFault::EofPublicationReply => cohort.lose_two_segment_eof_publication_reply(),
            TwoSegmentAckFault::EofWitnessReplies => cohort.lose_two_segment_eof_witness_apply_replies(),
            TwoSegmentAckFault::EofPrimaryReply => cohort.lose_two_segment_eof_primary_apply_reply(),
            TwoSegmentAckFault::EofReleaseReplies => cohort.lose_part_eof_release_replies(),
            TwoSegmentAckFault::EofRetirementReply => cohort.lose_two_segment_eof_retirement_reply(),
            TwoSegmentAckFault::EofSectionReleaseReply => cohort.lose_two_segment_eof_section_release_reply(),
        }
        let cohort = Arc::new(cohort);
        let mut frontend = setup_frontend_with_storage_handle_and_key_provider(
            cohort.route_handle().clone(), provider,
        );
        let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
        Arc::get_mut(&mut frontend).unwrap().test_retained_upload_part_fixture =
            Some(Arc::clone(&fixture));
        let (addr, guard) = start_test_server(frontend).await;

        let segment_size = crate::coordinator::INTERNAL_SEGMENT_SIZE;
        let tail = b"second encrypted segment";
        let mut data = vec![b'a'; segment_size];
        let first_crc = checksum::crc64::checksum(&data);
        data.extend_from_slice(tail);
        let crc = checksum::crc64::checksum(&data);
        tokio::task::spawn_blocking(move || {
            let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
            let raw = checksum::compute_checksum(checksum::ChecksumAlgorithm::Crc32c, &data);
            let checksum = base64::engine::general_purpose::STANDARD.encode(raw.bytes());
            let signed = sign_streaming_headers(
                "PUT", &uri, &addr, data.len(), &[("x-amz-checksum-crc32c", &checksum)],
            );
            let (first, tail) = data.split_at(segment_size);
            let wire = build_signed_chunked_chunks(&signed, &[first, tail]);
            let request = format!(
                "PUT {uri} HTTP/1.1\r\n\
                 Host: {addr}\r\n\
                 Authorization: {}\r\n\
                 x-amz-date: {}\r\n\
                 x-amz-content-sha256: {}\r\n\
                 content-encoding: aws-chunked\r\n\
                 x-amz-decoded-content-length: {}\r\n\
                 x-amz-checksum-crc32c: {checksum}\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256, data.len(), wire.len(),
            );
            let response = send_raw_http_request(&addr, &request, &wire);
            if !matches!(fault, TwoSegmentAckFault::None | TwoSegmentAckFault::Recoverable(_) | TwoSegmentAckFault::EofSectionReleaseReply) {
                assert!(response.starts_with("HTTP/1.1 500"), "{response}");
                assert!(response.contains("<Code>InternalError</Code>"), "{response}");
                return;
            }
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            let header = |name: &str| {
                response.lines().filter_map(|line| line.split_once(':'))
                    .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then(|| value.trim()))
            };
            assert_eq!(header("etag"), Some(server_core::etag::format_etag(crc).as_str()));
            assert_eq!(header("x-amz-checksum-crc32c"), Some(checksum.as_str()));
            assert_eq!(header("x-amz-server-side-encryption"), Some("AES256"));
        }).await.unwrap();
        assert!(fixture.stopped.lock().unwrap().is_empty());
        drop(guard);
        let cohort = Arc::try_unwrap(cohort).ok().expect("body worker released the fixture");
        tokio::task::spawn_blocking(move || {
            let sizes = [segment_size as u64, tail.len() as u64];
            match fault {
                TwoSegmentAckFault::None => cohort.finish_with_streamed_part(1, &sizes, crc),
                TwoSegmentAckFault::Recoverable(segment_index) => cohort.finish_after_append_ack_retry(1, sizes, crc, segment_index),
                TwoSegmentAckFault::ExhaustedTail => cohort.finish_with_exhausted_tail_ack(
                    1, (sizes[0], first_crc),
                    (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::TailInstallReply => cohort.finish_with_unconfirmed_tail_install(
                    1, (sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::TailPublicationReply => cohort.finish_with_unconfirmed_tail_publication(
                    1, (sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::TailWitnessReplies => cohort.finish_with_unconfirmed_tail_witness_apply(
                    1, (sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::TailPrimaryReply => cohort.finish_with_unconfirmed_tail_primary_apply(
                    1, (sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::TailRetirementReply => cohort.finish_with_unconfirmed_tail_retirement(
                    1, (sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail)),
                ),
                TwoSegmentAckFault::EofInstallReply => cohort.finish_with_unconfirmed_two_segment_eof_install(
                    1, [(sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail))],
                ),
                TwoSegmentAckFault::EofPublicationReply => cohort.finish_with_unconfirmed_two_segment_eof_publication(
                    1, [(sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail))],
                ),
                TwoSegmentAckFault::EofWitnessReplies => cohort.finish_with_unconfirmed_two_segment_eof_witness_apply(
                    1, [(sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail))],
                ),
                TwoSegmentAckFault::EofPrimaryReply => cohort.finish_with_unconfirmed_two_segment_eof_primary_apply(
                    1, [(sizes[0], first_crc), (sizes[1], checksum::crc64::checksum(tail))],
                ),
                TwoSegmentAckFault::EofReleaseReplies => cohort.finish_with_unconfirmed_two_segment_eof_release(1, sizes, crc),
                TwoSegmentAckFault::EofRetirementReply => cohort.finish_with_unconfirmed_two_segment_eof_retirement(1, sizes, crc),
                TwoSegmentAckFault::EofSectionReleaseReply => cohort.finish_with_lost_eof_section_release_reply(1, &sizes, crc),
            }
        })
        .await
        .unwrap()
        .expect("every replica retained the expected UploadPart state");
    }

    #[derive(Clone, Copy)]
    enum RetainedSseCustomerCase {
        Valid,
        WrongKey,
        MissingHeaders,
        InsecureTransport,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_tls_publishes_sse_c() {
        assert_retained_upload_part_signed_sse_c(RetainedSseCustomerCase::Valid).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_tls_rejects_wrong_sse_c_before_introduction() {
        assert_retained_upload_part_signed_sse_c(RetainedSseCustomerCase::WrongKey).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_tls_requires_sse_c_headers_before_introduction() {
        assert_retained_upload_part_signed_sse_c(RetainedSseCustomerCase::MissingHeaders).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_plaintext_rejects_sse_c_before_introduction() {
        assert_retained_upload_part_signed_sse_c(RetainedSseCustomerCase::InsecureTransport).await;
    }

    async fn assert_retained_upload_part_signed_sse_c(case: RetainedSseCustomerCase) {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use server_core::sse::{
            prepare_sse_customer_write, SseCustomerRequest, SseCustomerValidatorConfig,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_rustls::rustls::{
            pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName},
            ClientConfig, RootCertStore, ServerConfig,
        };

        // Use the repository's localhost CA on the client, with normal TLS peer verification.
        let provider = tls_provider::configured_provider();
        let cert = CertificateDer::from_pem_slice(include_bytes!(
            "../../../../s3-tests/testdata/localhost-cert.pem"
        )).unwrap();
        let private_key = PrivateKeyDer::from_pem_slice(include_bytes!(
            "../../../../s3-tests/testdata/localhost-key.pem"
        )).unwrap();
        let ca = CertificateDer::from_pem_slice(include_bytes!(
            "../../../../s3-tests/testdata/ca-cert.pem"
        )).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(ca).unwrap();
        let client = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions().unwrap()
            .with_root_certificates(roots).with_no_client_auth();
        let server = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions().unwrap()
            .with_no_client_auth().with_single_cert(vec![cert], private_key).unwrap();

        let tmp = test_util::tempdir();
        let bucket = storage::BucketName::try_from("retained-tls-sse-c").unwrap();
        let key = storage::ObjectKey::try_from("customer-key-part").unwrap();
        let customer_key = [42; 32];
        let validator = SseCustomerValidatorConfig::from_base64(1, &STANDARD.encode([9; 32])).unwrap();
        let customer = SseCustomerRequest::new(
            customer_key, STANDARD.encode(argmin_crypto::digest::md5(&customer_key).as_ref()),
        );
        let encryption = prepare_sse_customer_write(&validator, &customer).unwrap().encryption().clone();
        let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
            tmp.path(), &bucket, &key, storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY), encryption,
        ).unwrap();
        let cohort = Arc::new(cohort);
        let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
        let mut frontend = test_frontend_with_encryption(
            cohort.route_handle().clone(), test_managed_key_provider(), Some(validator),
        );
        frontend.test_retained_upload_part_fixture = Some(Arc::clone(&fixture));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let host = format!("localhost:{}", addr.port());
        let insecure = matches!(case, RetainedSseCustomerCase::InsecureTransport);
        let guard = ServerGuard(if insecure {
            tokio::spawn(serve(listener, vec![frontend], 8, 8, ServeConfig::default()))
        } else {
            tokio::spawn(serve_tls(
                listener, TlsAcceptor::from(Arc::new(server)), vec![frontend],
                8, 8, ServeConfig::default(),
            ))
        });

        const DATA: &[u8] = b"retained customer-encrypted part";
        let sent_key = if matches!(case, RetainedSseCustomerCase::WrongKey) { [43; 32] } else { customer_key };
        let key_b64 = STANDARD.encode(sent_key);
        let key_md5 = STANDARD.encode(argmin_crypto::digest::md5(&sent_key).as_ref());
        let customer_headers = [
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            ("x-amz-server-side-encryption-customer-key", key_b64.as_str()),
            ("x-amz-server-side-encryption-customer-key-md5", key_md5.as_str()),
        ];
        let sent_headers = if matches!(case, RetainedSseCustomerCase::MissingHeaders) {
            &[][..]
        } else {
            &customer_headers[..]
        };
        let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
        let signed = sign_streaming_headers("PUT", &uri, &host, DATA.len(), sent_headers);
        let wire = build_signed_chunked_chunks(&signed, &[DATA]);
        let mut request = format!(
            "PUT {uri} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\n\
             x-amz-date: {}\r\nx-amz-content-sha256: {}\r\n\
             content-encoding: aws-chunked\r\nx-amz-decoded-content-length: {}\r\n\
             Content-Length: {}\r\nConnection: close\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256,
            DATA.len(), wire.len(),
        );
        for (name, value) in sent_headers {
            use std::fmt::Write as _;
            write!(request, "{name}: {value}\r\n").unwrap();
        }
        request.push_str("\r\n");
        async fn exchange(
            stream: &mut (impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin),
            request: &[u8],
            wire: &[u8],
        ) -> String {
            stream.write_all(request).await.unwrap();
            stream.write_all(wire).await.unwrap();
            let mut received = Vec::new();
            loop {
                assert_ne!(stream.read_buf(&mut received).await.unwrap(), 0, "incomplete SSE-C response");
                if let Some((headers, _)) = String::from_utf8_lossy(&received).split_once("\r\n\r\n") {
                    if response_body_complete(&received, headers.len(), headers) {
                        return String::from_utf8(received).unwrap();
                    }
                }
            }
        }
        let reply = tokio::time::timeout(Duration::from_secs(10), async {
            let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
            if insecure {
                exchange(&mut socket, request.as_bytes(), &wire).await
            } else {
                let mut tls = tokio_rustls::TlsConnector::from(Arc::new(client))
                    .connect(ServerName::try_from("localhost").unwrap(), socket).await.unwrap();
                exchange(&mut tls, request.as_bytes(), &wire).await
            }
        }).await.expect("signed SSE-C UploadPart timed out");
        let crc = checksum::crc64::checksum(DATA);
        let published = matches!(case, RetainedSseCustomerCase::Valid);
        if published {
            assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
            let header = |name: &str| reply.lines().filter_map(|line| line.split_once(':'))
                .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then(|| value.trim()));
            assert_eq!(header("etag"), Some(server_core::etag::format_etag(crc).as_str()));
            assert_eq!(header(customer_headers[0].0), Some("AES256"));
            assert_eq!(header(customer_headers[2].0), Some(key_md5.as_str()));
            assert_eq!(header(customer_headers[1].0), None);
            assert_eq!(header("x-amz-server-side-encryption"), None);
        } else {
            let (code, message) = match case {
                RetainedSseCustomerCase::WrongKey => ("InvalidRequest", "encryption parameters did not match"),
                RetainedSseCustomerCase::MissingHeaders => ("InvalidRequest", "SSE-C headers are required for this multipart upload"),
                RetainedSseCustomerCase::InsecureTransport => ("InvalidArgument", "must be made over a secure connection"),
                RetainedSseCustomerCase::Valid => unreachable!(),
            };
            assert!(reply.starts_with("HTTP/1.1 400"), "{reply}");
            assert!(reply.contains(&format!("<Code>{code}</Code>")), "{reply}");
            assert!(reply.contains(message), "{reply}");
        }
        assert!(fixture.stopped.lock().unwrap().is_empty());
        drop(guard);
        let cohort = Arc::try_unwrap(cohort).ok().expect("SSE-C request finished using the cohort");
        tokio::task::spawn_blocking(move || {
            if published {
                cohort.finish_with_streamed_part(1, &[DATA.len() as u64], crc)
            } else {
                cohort.finish_without_stream_work()
            }
        }).await.unwrap().unwrap();
    }

    #[derive(Clone, Copy)]
    enum RetainedEmptyPartCase {
        Valid,
        BadSignature,
        BadChecksum,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_publishes_empty_part_without_shards() {
        assert_retained_upload_part_signed_empty(RetainedEmptyPartCase::Valid).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_rejects_bad_empty_terminal_signature() {
        assert_retained_upload_part_signed_empty(RetainedEmptyPartCase::BadSignature).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_signed_socket_rejects_bad_empty_checksum_before_introduction() {
        assert_retained_upload_part_signed_empty(RetainedEmptyPartCase::BadChecksum).await;
    }

    async fn assert_retained_upload_part_signed_empty(case: RetainedEmptyPartCase) {
        use base64::Engine;

        let tmp = test_util::tempdir();
        let bucket = storage::BucketName::try_from("retained-empty-part").unwrap();
        let key = storage::ObjectKey::try_from("authenticated-empty-eof").unwrap();
        let provider = test_managed_key_provider();
        let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
            .unwrap().encryption().clone();
        let checksum_config = checksum::MultipartChecksumConfig::new(checksum::ChecksumAlgorithm::Crc32c, None).unwrap();
        let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_checksummed_upload(
            tmp.path(), &bucket, &key, storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY), encryption, checksum_config,
        ).unwrap();
        let cohort = Arc::new(cohort);
        let fixture = Arc::new(crate::http::TestRetainedPartFixture::new(&cohort));
        let mut frontend = setup_frontend_with_storage_handle_and_key_provider(
            cohort.route_handle().clone(), provider,
        );
        Arc::get_mut(&mut frontend).unwrap().test_retained_upload_part_fixture = Some(Arc::clone(&fixture));
        let (addr, guard) = start_test_server(frontend).await;

        tokio::task::spawn_blocking(move || {
            let uri = format!("/{bucket}/{key}?partNumber=1&uploadId={upload}");
            let raw = checksum::compute_checksum(checksum::ChecksumAlgorithm::Crc32c, &[]);
            let checksum = if matches!(case, RetainedEmptyPartCase::BadChecksum) {
                // A valid four-byte CRC32C claim, with one bit changed before signing.
                base64::engine::general_purpose::STANDARD.encode(1_u32.to_be_bytes())
            } else {
                base64::engine::general_purpose::STANDARD.encode(raw.bytes())
            };
            let signed = sign_streaming_headers("PUT", &uri, &addr, 0, &[("x-amz-checksum-crc32c", &checksum)]);
            let mut wire = build_signed_chunked_chunks(&signed, &[]);
            if matches!(case, RetainedEmptyPartCase::BadSignature) {
                let last_hex = wire.len() - 5;
                wire[last_hex] = if wire[last_hex] == b'0' { b'1' } else { b'0' };
            }
            let request = format!(
                "PUT {uri} HTTP/1.1\r\n\
                 Host: {addr}\r\n\
                 Authorization: {}\r\n\
                 x-amz-date: {}\r\n\
                 x-amz-content-sha256: {}\r\n\
                 content-encoding: aws-chunked\r\n\
                 x-amz-decoded-content-length: 0\r\n\
                 x-amz-checksum-crc32c: {checksum}\r\n\
                 Content-Length: {}\r\n\
                 Connection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256, wire.len(),
            );
            let response = send_raw_http_request(&addr, &request, &wire);
            match case {
                RetainedEmptyPartCase::Valid => {
                    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                    let header = |name: &str| {
                        response.lines().filter_map(|line| line.split_once(':'))
                            .find_map(|(key, value)| key.eq_ignore_ascii_case(name).then(|| value.trim()))
                    };
                    let crc = checksum::crc64::checksum(&[]);
                    assert_eq!(header("etag"), Some(server_core::etag::format_etag(crc).as_str()));
                    assert_eq!(header("x-amz-checksum-crc32c"), Some(checksum.as_str()));
                    assert_eq!(header("x-amz-server-side-encryption"), Some("AES256"));
                }
                RetainedEmptyPartCase::BadSignature => {
                    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
                    assert!(response.contains("<Code>SignatureDoesNotMatch</Code>"), "{response}");
                }
                RetainedEmptyPartCase::BadChecksum => {
                    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
                    assert!(response.contains("<Code>BadDigest</Code>"), "{response}");
                    assert!(response.contains("CRC32C you specified did not match"), "{response}");
                }
            }
        }).await.unwrap();
        assert!(fixture.stopped.lock().unwrap().is_empty());
        drop(guard);
        let cohort = Arc::try_unwrap(cohort).ok().expect("body worker released the fixture");
        tokio::task::spawn_blocking(move || {
            if matches!(case, RetainedEmptyPartCase::Valid) {
                cohort.finish_with_empty_crc32c_part(1)
            } else {
                cohort.finish_without_stream_work()
            }
        }).await.unwrap().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retained_upload_part_fixture_enforces_signed_request_subject() {
        let tmp = test_util::tempdir();
        let bucket = storage::BucketName::try_from("retained-http-part").unwrap();
        let key = storage::ObjectKey::try_from("seeded-key").unwrap();
        let provider = test_managed_key_provider();
        let encryption = server_core::sse::prepare_managed_encryption_write(&provider)
            .unwrap()
            .encryption()
            .clone();
        let (cohort, upload) = storage::test_support::TestRetainedUploadPartCohort::start_with_upload(
            tmp.path(),
            &bucket,
            &key,
            storage::OwnerIdentity::from_principal(TEST_ACCESS_KEY),
            encryption,
        )
        .unwrap();
        let frontend = setup_frontend_with_storage_handle_and_key_provider(
            cohort.route_handle().clone(),
            provider,
        );
        let (addr, guard) = start_test_server(frontend).await;

        tokio::task::spawn_blocking(move || {
            let send = |method: &str, uri: &str, signed_uri: &str| {
                let signed = sign_headers(method, signed_uri, &addr, &[], &[]);
                let request = format!(
                    "{method} {uri} HTTP/1.1\r\n\
                     Host: {addr}\r\n\
                     Authorization: {}\r\n\
                     x-amz-date: {}\r\n\
                     x-amz-content-sha256: {}\r\n\
                     Content-Length: 0\r\n\
                     Connection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256
                );
                send_raw_http_request(&addr, &request, &[])
            };

            let key = key.as_str();
            let upload_xml = format!("<UploadId>{upload}</UploadId>");
            let matching_list_uri = format!("/{bucket}/{key}?uploadId={upload}");
            let crossed_list_uri = format!("/{bucket}/different-key?uploadId={upload}");
            let bad_signature = send("GET", &matching_list_uri, &crossed_list_uri);
            assert!(bad_signature.starts_with("HTTP/1.1 403"), "{bad_signature}");
            assert!(bad_signature.contains("<Code>SignatureDoesNotMatch</Code>"), "{bad_signature}");

            let crossed = send("GET", &crossed_list_uri, &crossed_list_uri);
            assert!(crossed.starts_with("HTTP/1.1 404"), "{crossed}");
            assert!(crossed.contains("<Code>NoSuchUpload</Code>"), "{crossed}");
            assert!(crossed.contains(&upload_xml), "{crossed}");

            // The routed streaming UploadPart preflight must also reach the
            // exact subject before it parses partNumber or starts a session.
            for (target, expected_status, expected_code, expected_subject) in [
                (key, "HTTP/1.1 400", "<Code>InvalidArgument</Code>", "<ArgumentName>partNumber</ArgumentName>"),
                ("different-key", "HTTP/1.1 404", "<Code>NoSuchUpload</Code>", upload_xml.as_str()),
            ] {
                let uri = format!("/{bucket}/{target}?uploadId={upload}&partNumber=0");
                let response = send("PUT", &uri, &uri);
                assert!(response.starts_with(expected_status), "{response}");
                assert!(response.contains(expected_code), "{response}");
                assert!(response.contains(expected_subject), "{response}");
            }

            let matching = send("GET", &matching_list_uri, &matching_list_uri);
            assert!(matching.starts_with("HTTP/1.1 200"), "{matching}");
            assert!(matching.contains("<ListPartsResult"), "{matching}");
            assert!(matching.contains(&upload_xml), "{matching}");
            assert!(matching.contains(&format!("<Key>{key}</Key>")), "{matching}");
            assert!(!matching.contains("<Part>"), "{matching}");
        })
        .await
        .unwrap();
        // Requests and their blocking workers have finished; stop accepting
        // HTTP work before joining the storage fixture's listeners.
        drop(guard);
        tokio::task::spawn_blocking(move || cohort.finish_without_stream_work())
            .await
            .unwrap()
            .expect("invalid signed PUTs must leave no session or pending command on any member");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_upload_part_bad_terminal_signature_aborts_promoted_session() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = vec![b'p'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        let uri = format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}");
        let signed = sign_streaming_headers("PUT", &uri, &addr, body.len(), &[]);
        let wire = build_signed_chunked_body_with_bad_terminal_signature(&signed, &body);
        let request = format!(
            "PUT {uri} HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            body.len(),
            wire.len()
        );
        let response = send_raw_http_request(&addr, &request, &wire);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>SignatureDoesNotMatch</Code>"),
            "expected SignatureDoesNotMatch body, got: {response}"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming session leaked after UploadPart bad terminal signature"
        );
        assert_signed_list_parts_empty(&addr, "mybucket", "mykey", &upload_id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_bad_checksum_aborts_promoted_session() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = vec![b'p'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        let checksum = "AAAAAA==";
        let signed = sign_streaming_headers(
            "PUT",
            "/mybucket/mykey",
            &addr,
            body.len(),
            &[("x-amz-checksum-crc32", checksum)],
        );
        let wire = build_signed_chunked_body(&signed, &body);

        let request = format!(
            "PUT /mybucket/mykey HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
x-amz-checksum-crc32: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            body.len(),
            checksum,
            wire.len()
        );
        let response = send_raw_http_request(&addr, &request, &wire);

        assert!(
            response.starts_with("HTTP/1.1 400"),
            "expected 400 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>BadDigest</Code>"),
            "expected BadDigest body, got: {response}"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming session leaked after PutObject bad checksum"
        );
        assert_signed_head_not_found(&addr, "mybucket", "mykey");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_bad_terminal_signature_aborts_promoted_session() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = vec![b's'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        let signed = sign_streaming_headers("PUT", "/mybucket/mykey", &addr, body.len(), &[]);
        let wire = build_signed_chunked_body_with_bad_terminal_signature(&signed, &body);

        let request = format!(
            "PUT /mybucket/mykey HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
content-encoding: aws-chunked\r\n\
x-amz-decoded-content-length: {}\r\n\
Content-Length: {}\r\n\
Connection: close\r\n\r\n",
            signed.authorization,
            signed.amz_date,
            signed.amz_content_sha256,
            body.len(),
            wire.len()
        );
        let response = send_raw_http_request(&addr, &request, &wire);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>SignatureDoesNotMatch</Code>"),
            "expected SignatureDoesNotMatch body, got: {response}"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming session leaked after PutObject bad terminal signature"
        );
        assert_signed_head_not_found(&addr, "mybucket", "mykey");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn presigned_streaming_markers_validate_the_raw_put_body_like_aws() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let payload = b"hello";
        let zero_signature = "0".repeat(64);
        let signed_wire = format!(
            "5;chunk-signature={zero_signature}\r\nhello\r\n\
             0;chunk-signature={zero_signature}\r\n\r\n"
        )
        .into_bytes();
        let response = send_presigned_streaming_request(
            &addr,
            "/mybucket/signed-wire",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            payload.len(),
            None,
            &signed_wire,
        );
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>IncompleteBody</Code>"),
            "{response}"
        );
        assert!(
            response.contains("<NumberBytesExpected>5</NumberBytesExpected>"),
            "{response}"
        );
        assert!(
            response.contains(&format!(
                "<NumberBytesProvided>{}</NumberBytesProvided>",
                signed_wire.len()
            )),
            "{response}"
        );
        assert!(!response.contains("<Resource>"), "{response}");
        assert_signed_head_not_found(&addr, "mybucket", "signed-wire");

        let unsigned_wire = b"5\r\nhello\r\n0\r\n\r\n";
        let response = send_presigned_streaming_request(
            &addr,
            "/mybucket/missing-chunk-signatures",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            payload.len(),
            None,
            unsigned_wire,
        );
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>IncompleteBody</Code>"),
            "{response}"
        );
        assert!(
            response.contains(&format!(
                "<NumberBytesProvided>{}</NumberBytesProvided>",
                unsigned_wire.len()
            )),
            "{response}"
        );
        assert_signed_head_not_found(&addr, "mybucket", "missing-chunk-signatures");

        let response = send_presigned_streaming_request(
            &addr,
            "/mybucket/raw-exact",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            payload.len(),
            None,
            payload,
        );
        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>XAmzContentSHA256Mismatch</Code>"),
            "{response}"
        );
        assert!(
            response.contains(
                "<ClientComputedContentSHA256>STREAMING-AWS4-HMAC-SHA256-PAYLOAD</ClientComputedContentSHA256>"
            ),
            "{response}"
        );
        assert!(
            response.contains(&format!(
                "<S3ComputedContentSHA256>{}</S3ComputedContentSHA256>",
                sha256_hex(payload)
            )),
            "{response}"
        );
        assert!(!response.contains("<Resource>"), "{response}");
        assert_signed_head_not_found(&addr, "mybucket", "raw-exact");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn presigned_streaming_put_trailer_bodies_use_safe_client_errors() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let zero_signature = "0".repeat(64);
        let signed_wire = format!(
            "5;chunk-signature={zero_signature}\r\nhello\r\n\
             0;chunk-signature={zero_signature}\r\n\
             x-amz-checksum-crc32:NhCmhg==\r\n\
             x-amz-trailer-signature:{zero_signature}\r\n\r\n"
        )
        .into_bytes();
        let unsigned_wire = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n";

        for (key, payload_hash, wire) in [
            (
                "signed-trailer",
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                signed_wire.as_slice(),
            ),
            (
                "unsigned-trailer",
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                unsigned_wire.as_slice(),
            ),
        ] {
            let response = send_presigned_streaming_request(
                &addr,
                &format!("/mybucket/{key}"),
                payload_hash,
                5,
                Some("x-amz-checksum-crc32"),
                wire,
            );
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(
                response.contains("<Code>MalformedTrailerError</Code>"),
                "{response}"
            );
            assert_signed_head_not_found(&addr, "mybucket", key);

            let raw_key = format!("{key}-raw-exact");
            let response = send_presigned_streaming_request(
                &addr,
                &format!("/mybucket/{raw_key}"),
                payload_hash,
                5,
                Some("x-amz-checksum-crc32"),
                b"hello",
            );
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(
                response.contains("<Code>XAmzContentSHA256Mismatch</Code>"),
                "{response}"
            );
            assert!(response.contains(payload_hash), "{response}");
            assert!(!response.contains("<Resource>"), "{response}");
            assert_signed_head_not_found(&addr, "mybucket", &raw_key);

            let short_key = format!("{key}-raw-short");
            let response = send_presigned_streaming_request(
                &addr,
                &format!("/mybucket/{short_key}"),
                payload_hash,
                5,
                Some("x-amz-checksum-crc32"),
                b"hell",
            );
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(
                response.contains("<Code>IncompleteBody</Code>"),
                "{response}"
            );
            assert!(
                response.contains("<NumberBytesExpected>5</NumberBytesExpected>"),
                "{response}"
            );
            assert!(
                response.contains("<NumberBytesProvided>4</NumberBytesProvided>"),
                "{response}"
            );
            assert_signed_head_not_found(&addr, "mybucket", &short_key);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn presigned_streaming_marker_does_not_decode_or_commit_an_upload_part() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let zero_signature = "0".repeat(64);
        let wire = format!(
            "5;chunk-signature={zero_signature}\r\nhello\r\n\
             0;chunk-signature={zero_signature}\r\n\r\n"
        )
        .into_bytes();
        let response = send_presigned_streaming_request(
            &addr,
            &format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}"),
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            5,
            None,
            &wire,
        );

        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>IncompleteBody</Code>"),
            "{response}"
        );

        let signed_trailer_wire = format!(
            "5;chunk-signature={zero_signature}\r\nhello\r\n\
             0;chunk-signature={zero_signature}\r\n\
             x-amz-checksum-crc32:NhCmhg==\r\n\
             x-amz-trailer-signature:{zero_signature}\r\n\r\n"
        )
        .into_bytes();
        let unsigned_trailer_wire = b"5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n";
        for (payload_hash, body, expected_code) in [
            (
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                signed_trailer_wire.as_slice(),
                "MalformedTrailerError",
            ),
            (
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                b"hello".as_slice(),
                "MalformedTrailerError",
            ),
            (
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
                b"hell".as_slice(),
                "IncompleteBody",
            ),
            (
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                unsigned_trailer_wire.as_slice(),
                "MalformedTrailerError",
            ),
            (
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                b"hello".as_slice(),
                "MalformedTrailerError",
            ),
            (
                "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                b"hell".as_slice(),
                "IncompleteBody",
            ),
        ] {
            let response = send_presigned_streaming_request(
                &addr,
                &format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}"),
                payload_hash,
                5,
                Some("x-amz-checksum-crc32"),
                body,
            );
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            assert!(
                response.contains(&format!("<Code>{expected_code}</Code>")),
                "{response}"
            );
            assert_signed_list_parts_empty(&addr, "mybucket", "mykey", &upload_id);
        }
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming session leaked after presigned UploadPart rejection"
        );
        assert_signed_list_parts_empty(&addr, "mybucket", "mykey", &upload_id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_abort_guard_cleans_promoted_session_on_drop() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let body = vec![b'x'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        let signed = sign_headers("PUT", "/mybucket/mykey", "localhost", &body, &[]);
        let content_length = body.len().to_string();
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
                ("content-length", &content_length),
            ],
        );
        let ctx = Arc::new(
            frontend
                .prepare_streaming_put(&req, "mybucket", "mykey", false)
                .unwrap(),
        );
        let session_id = frontend.start_streaming_put_session(&ctx).unwrap();
        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });

        let guard = StreamingAbortGuard::new(&state);
        guard.arm_put(&ctx, &session_id);
        drop(guard);

        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming PUT abort guard left a durable stream session behind"
        );
    }

    #[test]
    fn same_epoch_renewal_extends_streaming_put_effect_authority_while_open() {
        let clock = storage::test_support::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let frontend = setup_dynamic_frontend(tmp.path());
        create_test_bucket(&frontend, "captured-stream-effect-deadline");
        let storage_cluster = frontend.coordinator.storage_node_for_request();
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());

        let body = b"body completed before captured route expiry";
        let signed = sign_headers(
            "PUT",
            "/captured-stream-effect-deadline/key",
            "localhost",
            body,
            &[],
        );
        let content_length = body.len().to_string();
        let req = make_s3req(
            "PUT",
            "/captured-stream-effect-deadline/key",
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
                ("content-length", &content_length),
            ],
        );
        let ctx = frontend
            .prepare_streaming_put(&req, "captured-stream-effect-deadline", "key", false)
            .unwrap();
        let session_id = frontend.start_streaming_put_session(&ctx).unwrap();
        frontend
            .streaming_append_segment(&ctx, &session_id, 0, body)
            .unwrap();

        // With no replacement publication pending, heartbeat renewal keeps
        // the same admitted generation usable for later stream effects.
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
        clock.set(2_000);

        frontend
            .heartbeat_streaming_put_object(&ctx, &session_id)
            .unwrap();
        let late = b"late";
        frontend
            .streaming_append_segment(&ctx, &session_id, 1, late)
            .unwrap();
        let complete_body = [body.as_slice(), late.as_slice()].concat();
        frontend
            .finalize_streaming_put(
                &ctx,
                &session_id,
                checksum::crc64::checksum(&complete_body),
                complete_body.len() as u64,
                &[],
            )
            .unwrap();
    }

    #[test]
    fn same_epoch_renewal_extends_post_and_upload_part_effect_authority_while_open() {
        let clock = storage::test_support::test_time_override_guard(1_000);
        let tmp = test_util::tempdir();
        let frontend = setup_dynamic_frontend(tmp.path());
        create_test_bucket(&frontend, "captured-post-effect-deadline");
        let storage_cluster = frontend.coordinator.storage_node_for_request();
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());

        let post_body = b"POST body completed before captured route expiry";
        let post_req = make_s3req(
            "POST",
            "/captured-post-effect-deadline",
            &[("host", "localhost")],
        );
        let fields = sign_post_policy_fields("captured-post-effect-deadline", "key", &[], &[]);
        let post_ctx = frontend
            .prepare_streaming_post_object(
                &post_req,
                "captured-post-effect-deadline",
                &fields,
                Some("upload.txt"),
            )
            .unwrap();
        frontend
            .streaming_append_post_segment(&post_ctx, 0, post_body)
            .unwrap();
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
        clock.set(2_000);

        let late = b"late";
        frontend
            .streaming_append_post_segment(&post_ctx, 1, late)
            .unwrap();
        let complete_post_body = [post_body.as_slice(), late.as_slice()].concat();
        frontend
            .finalize_streaming_post_object(
                &post_ctx,
                checksum::crc64::checksum(&complete_post_body),
                complete_post_body.len() as u64,
                None,
            )
            .unwrap();
        drop(post_ctx);

        clock.set(1_000);
        let upload_id =
            create_test_bucket_and_upload(&frontend, "captured-part-effect-deadline", "key");
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(2_000).unwrap());
        let part_body = b"UploadPart body completed before captured route expiry";
        let uri = format!("/captured-part-effect-deadline/key?partNumber=1&uploadId={upload_id}");
        let signed = sign_headers("PUT", &uri, "localhost", part_body, &[]);
        let part_req = make_s3req(
            "PUT",
            &uri,
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
            ],
        );
        let part_ctx = frontend
            .prepare_streaming_part(
                &part_req,
                "captured-part-effect-deadline",
                "key",
                &upload_id,
                "1",
            )
            .unwrap();
        frontend
            .streaming_append_part_segment(&part_ctx, 0, part_body)
            .unwrap();
        storage_cluster
            .test_store_route_map_validity(storage::RouteMapValidity::until_ms(5_000).unwrap());
        clock.set(2_000);

        frontend
            .streaming_append_part_segment(&part_ctx, 1, late)
            .unwrap();
        let complete_part_body = [part_body.as_slice(), late.as_slice()].concat();
        frontend
            .finalize_streaming_part(
                &part_ctx,
                checksum::crc64::checksum(&complete_part_body),
                complete_part_body.len() as u64,
                &[],
                None,
            )
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_promotes_only_after_one_full_segment() {
        use storage::test_support::StorageClusterSchedulingTestSupport as _;
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let starts = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&starts);
        let _hook = frontend.test_storage_cluster.test_install_before_stream_put_create_pending_install_hook(
            Arc::new(move || { observed.fetch_add(1, Ordering::SeqCst); }),
        );
        let (addr, _guard) = start_test_server(frontend).await;
        tokio::task::spawn_blocking(move || {
            for (key, extra) in [("one-shot", 0), ("promoted", 1)] {
                let uri = format!("/mybucket/{key}");
                let body = vec![b'x'; crate::coordinator::INTERNAL_SEGMENT_SIZE + extra];
                let signed = sign_headers("PUT", &uri, &addr, &body, &[]);
                let request = format!(
                    "PUT {uri} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len(),
                );
                let response = send_raw_http_request(&addr, &request, &body);
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                assert_eq!(starts.load(Ordering::SeqCst), extra, "{key}");
            }
        }).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_first_append_failure_cleans_confirmed_promotion() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let cluster = Arc::clone(&frontend.test_storage_cluster);
        let writes = storage::test_support::install_payload_shard_write_attempt_hook(
            &cluster,
            Arc::new(|attempt| {
                if attempt == 1 {
                    Ok(())
                } else {
                    Err(storage::test_support::payload_shard_write_retryable_convergence_failure())
                }
            }),
        );
        let (addr, _guard) = start_test_server(frontend).await;
        tokio::task::spawn_blocking(move || {
            let body = vec![b'x'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
            let signed = sign_headers("PUT", "/mybucket/first-append", &addr, &body, &[]);
            let request = format!(
                "PUT /mybucket/first-append HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len(),
            );
            let response = send_raw_http_request(&addr, &request, &body);
            assert!(response.starts_with("HTTP/1.1 503"), "{response}");
            assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
            assert_signed_head_not_found(&addr, "mybucket", "first-append");
        }).await.unwrap();
        let writes = writes.finish();
        assert_eq!(writes.count(), 2, "must fail after staging the first shard");
        assert!(writes.all_absent().unwrap());
        assert_eq!(storage::test_support::stream_upload_session_count(&cluster).unwrap(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_promotion_cancellation_cleans_session_without_appending() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let body = vec![b'x'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        let signed = sign_headers("PUT", "/mybucket/mykey", "localhost", &body, &[]);
        let content_length = body.len().to_string();
        let req = make_s3req(
            "PUT",
            "/mybucket/mykey",
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
                ("content-length", &content_length),
            ],
        );
        let ctx = Arc::new(
            frontend
                .prepare_streaming_put(&req, "mybucket", "mykey", false)
                .unwrap(),
        );
        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });

        use storage::test_support::StorageClusterSchedulingTestSupport as _;
        const PROGRESS_TIMEOUT: Duration = Duration::from_secs(30);
        let guard = StreamingAbortGuard::new(&state);
        let worker_guard = Arc::clone(&guard);
        let worker_state = Arc::clone(&state);
        let worker_ctx = Arc::clone(&ctx);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::sync_channel(0);
        let paused = Mutex::new(Some((entered_tx, resume_rx)));
        let pause = frontend.test_storage_cluster.test_install_before_stream_put_create_pending_install_hook(
            Arc::new(move || {
                if let Some((entered, resume)) = lock_mutex_unpoisoned(&paused).take() {
                    entered.send(()).unwrap();
                    resume.recv_timeout(PROGRESS_TIMEOUT).unwrap();
                }
            }),
        );
        let writes = storage::test_support::install_payload_shard_write_attempt_hook(
            &frontend.test_storage_cluster,
            Arc::new(|_| Ok(())),
        );
        let join = tokio::spawn(async move {
            let mut flush_data = PooledSegmentBuffer::new(&worker_state);
            flush_data.extend_from_slice(&body[..crate::coordinator::INTERNAL_SEGMENT_SIZE]);
            append_streaming_put_buffer(
                &worker_state,
                &worker_ctx,
                &mut StreamingPutAppendState {
                    session_id: &mut None,
                    segment_index: &mut 0,
                    timing: &mut StreamingBodyTiming::default(),
                    abort_guard: &worker_guard,
                },
                flush_data,
                body.len() as u64,
            ).await
        });
        tokio::time::timeout(PROGRESS_TIMEOUT, entered_rx)
            .await
            .expect("promotion must reach durable creation")
            .unwrap();
        join.abort();
        assert!(matches!(join.await, Err(error) if error.is_cancelled()));
        resume_tx.send(()).unwrap();

        // Keep the test's observer/abort owner until the detached worker has
        // armed it and returned. Otherwise zero sessions could mean the worker
        // has not installed its session yet, rather than that cleanup ran.
        tokio::time::timeout(PROGRESS_TIMEOUT, async {
            while Arc::strong_count(&guard) != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("canceled promotion worker must finish");
        drop(pause);
        let session_id = match &*lock_mutex_unpoisoned(&guard.cleanup) {
            Some(StreamingAbortCleanup::Put { session_id, .. }) => session_id.clone(),
            _ => panic!("promotion must arm cleanup even after its request is canceled"),
        };
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                .unwrap(),
            1,
        );
        assert!(!guard.put_heartbeat_started.load(Ordering::Acquire));
        assert_eq!(writes.finish().count(), 0, "a canceled promotion wrote shards");
        assert!(
            frontend.test_storage_cluster.test_stream_upload_reservation_exists(
                ctx.bucket(), ctx.key(), &session_id,
            ).unwrap(),
            "the armed guard must own a real outstanding reservation before Drop",
        );
        drop(guard);

        tokio::time::timeout(PROGRESS_TIMEOUT, async {
            loop {
                let absent = storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap() == 0;
                let reserved = frontend.test_storage_cluster.test_stream_upload_reservation_exists(
                    ctx.bucket(), ctx.key(), &session_id,
                ).unwrap();
                if absent && !reserved {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }).await.expect("abort guard must remove the canceled promotion's session and reservation");
    }

    #[test]
    fn streaming_put_lost_creation_reply_does_not_append_or_abort() {
        use storage::test_support::StorageClusterFailureTestSupport as _;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let cluster = &frontend.test_storage_cluster;
        let lost_reply = cluster.test_lose_next_stream_put_creation_reply();
        let aborts = cluster.test_fail_retained_stream_abort_with_contention_for_attempts(0);
        let writes = storage::test_support::install_payload_shard_write_attempt_hook(
            cluster,
            Arc::new(|_| Ok(())),
        );

        // Shutdown joins the runtime's blocking tasks before we check for
        // abort attempts, including cleanup spawned by request Drop.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
            tokio::task::spawn_blocking(move || {
                let body = vec![b'x'; crate::coordinator::INTERNAL_SEGMENT_SIZE + 1];
                let signed =
                    sign_headers("PUT", "/mybucket/lost-creation", &addr, &body, &[]);
                let request = format!(
                    "PUT /mybucket/lost-creation HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, body.len(),
                );
                let response = send_raw_http_request(&addr, &request, &body);
                assert!(response.starts_with("HTTP/1.1 503"), "{response}");
                assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
                assert_signed_head_not_found(&addr, "mybucket", "lost-creation");
            }).await.unwrap();
        });
        drop(runtime);

        assert_eq!(lost_reply.invocation_count(), 1, "the durable reply must be suppressed");
        assert_eq!(writes.finish().count(), 0, "no first-append shard dispatch");
        assert_eq!(aborts.invocation_count(), 0, "HTTP must not try retained abort");
        let bucket = storage::BucketName::try_from("mybucket".to_string()).unwrap();
        let key = storage::ObjectKey::try_from("lost-creation".to_string()).unwrap();
        let sessions = storage::test_support::stream_upload_session_ids_for_object(
            cluster, &bucket, &key,
        ).unwrap();
        let [session_id] = sessions.as_slice() else {
            panic!("one durably created session must survive the lost reply");
        };
        assert!(cluster.test_stream_upload_reservation_exists(&bucket, &key, session_id).unwrap());
        let staged = cluster.test_capture_stream_upload_payload(&bucket, &key, session_id).unwrap();
        assert!(staged.is_empty(), "creation must not include a first append");

        // Cleanup is safe now that the test has read the exact durable session
        // identity; this also proves the abort observer covers this subject.
        let admission = frontend.coordinator.admit_storage_route_for_request().unwrap();
        let cleanup = frontend.coordinator.retained_stream_upload_cleanup(&admission, &bucket, &key).unwrap();
        frontend.coordinator.abort_stream_upload_with_retained_cleanup(&cleanup, session_id).unwrap();
        assert_eq!(aborts.invocation_count(), 1);
        assert!(!cluster.test_stream_upload_reservation_exists(&bucket, &key, session_id).unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_post_abort_guard_cleans_session_created_after_request_drop() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let req = make_s3req("POST", "/mybucket", &[("host", "localhost")]);
        let fields = sign_post_policy_fields("mybucket", "mykey", &[], &[]);
        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });

        let guard = StreamingAbortGuard::new(&state);
        let worker_guard = Arc::clone(&guard);
        let worker_frontend = Arc::clone(&frontend);
        let join = tokio::task::spawn_blocking(move || {
            let ctx = worker_frontend
                .prepare_streaming_post_object(&req, "mybucket", &fields, Some("upload.txt"))
                .unwrap();
            let ctx = Arc::new(ctx);
            worker_guard.arm_post(&ctx);
            (
                ctx.session_id().clone(),
                worker_guard.put_heartbeat_started.load(Ordering::Acquire),
            )
        });
        drop(guard);

        let (session_id, heartbeat_started) = join.await.unwrap();
        assert!(
            heartbeat_started,
            "streaming POST must renew the PutObject stream proof while the request is active"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming POST abort guard left session {session_id:?} after request-side drop"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_part_abort_guard_cleans_session_created_after_request_drop() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let uri = format!("/mybucket/mykey?partNumber=1&uploadId={upload_id}");
        let signed = sign_headers("PUT", &uri, "localhost", b"", &[]);
        let req = make_s3req(
            "PUT",
            &uri,
            &[
                ("host", "localhost"),
                ("authorization", &signed.authorization),
                ("x-amz-date", &signed.amz_date),
                ("x-amz-content-sha256", &signed.amz_content_sha256),
            ],
        );
        let state = Arc::new(ServerState {
            pool: vec![Arc::clone(&frontend)],
            host_id: frontend.host_id.clone(),
            counter: AtomicUsize::new(0),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(8)),
            _request_admission_capacity_guard: observability::request_admission_capacity_guard(8),
            segment_buffer_pool: SegmentBufferPool::new(8),
            config: ServeConfig::default(),
            endpoint_kind: EndpointKind::S3Only,
        });

        let guard = StreamingAbortGuard::new(&state);
        let worker_guard = Arc::clone(&guard);
        let worker_frontend = Arc::clone(&frontend);
        let upload_id_for_worker = upload_id.clone();
        let join = tokio::task::spawn_blocking(move || {
            let ctx = worker_frontend
                .prepare_streaming_part(&req, "mybucket", "mykey", &upload_id_for_worker, "1")
                .unwrap();
            let ctx = Arc::new(ctx);
            worker_guard.arm_part(&ctx);
            ctx.session_id().clone()
        });
        drop(guard);

        let session_id = join.await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "streaming UploadPart abort guard left session {session_id:?} after request-side drop"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn denied_streaming_put_responds_before_full_body_is_sent() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let request = format!(
            "PUT /mybucket/mykey HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n"
        );
        let (response, bytes_sent) =
            denied_streaming_request_response(&addr, request, TOTAL_BODY_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>AccessDenied</Code>"),
            "expected AccessDenied body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "server read the full denied PUT body before responding: sent {bytes_sent} bytes"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn denied_streaming_upload_part_responds_before_full_body_is_sent() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let request = format!(
            "PUT /mybucket/mykey?partNumber=1&uploadId={upload_id} HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n"
        );
        let (response, bytes_sent) =
            denied_streaming_request_response(&addr, request, TOTAL_BODY_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>AccessDenied</Code>"),
            "expected AccessDenied body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "server read the full denied UploadPart body before responding: sent {bytes_sent} bytes"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn put_multipart_upload_without_part_number_rejects_large_partial_body_immediately() {
        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let upload_id = create_test_bucket_and_upload(&frontend, "mybucket", "mykey");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;
        let declared_body_bytes = MAX_BUFFERED_CONTROL_BODY_SIZE + 1;

        for copy_source_header in ["", "x-amz-copy-source: mybucket/source\r\n"] {
            let mut stream = StdTcpStream::connect(&addr).unwrap();
            stream
                .write_all(
                    format!(
                        "PUT /mybucket/mykey?uploadId={upload_id} HTTP/1.1\r\n\
                         Host: {addr}\r\n\
                         {copy_source_header}\
                         Content-Length: {declared_body_bytes}\r\n\
                         Connection: keep-alive\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .unwrap();
            stream.write_all(b"x").unwrap();

            // This URI-level rejection does not consume the declared body.
            // Keep the client write side open until the server's explicit
            // Connection: close response is complete; half-closing as soon as
            // headers arrive can make Hyper treat the incomplete request as a
            // disconnect while it is still delivering the chunked XML body.
            // Receiving the complete response first still proves routing did
            // not wait for the declared body, its size limit, or the body idle
            // timeout.
            let response = read_http_response(&mut stream, Duration::from_secs(3));
            let _ = stream.shutdown(Shutdown::Write);

            assert!(response.starts_with("HTTP/1.1 405"), "{response}");
            assert!(
                response.to_ascii_lowercase().contains("connection: close"),
                "{response}"
            );
            assert!(
                response.contains("<Code>MethodNotAllowed</Code>"),
                "{response}"
            );
            assert!(response.contains("<Method>PUT</Method>"), "{response}");
            assert!(
                response.contains("<ResourceType>UPLOAD</ResourceType>"),
                "{response}"
            );
            assert!(
                !response.contains("MaxMessageLengthExceeded"),
                "request shape must win over buffered body size: {response}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn options_preflight_responds_before_full_body_is_sent() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let request = format!(
            "OPTIONS /mybucket HTTP/1.1\r\n\
Host: {addr}\r\n\
Origin: http://example.com\r\n\
Access-Control-Request-Method: GET\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n"
        );
        let (response, bytes_sent) =
            response_before_request_body_sent(&addr, request, TOTAL_BODY_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            !response.contains("MaxMessageLengthExceeded"),
            "OPTIONS preflight should not reject based on ignored body size: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "OPTIONS with an unread request body must close after its response: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "server read the full OPTIONS body before responding: sent {bytes_sent} bytes"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn admission_timeout_delivers_complete_response_before_closing_unread_body() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let config = ServeConfig {
            request_wait_timeout: Duration::from_millis(20),
            ..ServeConfig::default()
        };
        let (addr, _guard) = start_test_server_with_config(frontend, config, 0).await;
        let request = format!(
            "PUT /admission-timeout-bucket/key HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n"
        );

        let (response, bytes_sent) =
            response_before_request_body_sent(&addr, request, TOTAL_BODY_BYTES);

        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(response.contains("<Code>SlowDown</Code>"), "{response}");
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "admission timeout with an unread body must close after its response: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "admission timeout consumed the full request body: sent {bytes_sent} bytes"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn buffered_body_limit_error_delivers_complete_response_before_closing() {
        const TOTAL_BODY_BYTES: usize = MAX_CORS_CONFIGURATION_BYTES + (64 * 1024);

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        let (addr, _guard) = start_test_server(frontend).await;
        let request = format!(
            "PUT /oversized-cors-bucket?cors HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n"
        );

        let (response, bytes_sent) =
            response_before_request_body_sent(&addr, request, TOTAL_BODY_BYTES);

        assert!(response.starts_with("HTTP/1.1 400"), "{response}");
        assert!(
            response.contains("<Code>MaxMessageLengthExceeded</Code>"),
            "{response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "body-limit failure must close after its response: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "body-limit failure consumed the full request body: sent {bytes_sent} bytes"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_missing_content_sha256_closes_before_full_body_is_sent() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = vec![b'x'; TOTAL_BODY_BYTES];
        let signed = sign_headers("PUT", "/mybucket/mykey", &addr, &body, &[]);
        let request = format!(
            "PUT /mybucket/mykey HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n",
            signed.authorization, signed.amz_date
        );
        let (response, bytes_sent) =
            denied_streaming_request_response(&addr, request, TOTAL_BODY_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 400"),
            "expected 400 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("Missing required header for this request: x-amz-content-sha256"),
            "expected missing x-amz-content-sha256 body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "server read the full missing-sha256 PUT body before responding: sent {bytes_sent} bytes"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "missing-sha256 PUT should not create a stream session"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_put_object_lock_without_checksum_closes_before_full_body_is_sent() {
        const TOTAL_BODY_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let body = vec![b'x'; TOTAL_BODY_BYTES];
        let signed = sign_headers(
            "PUT",
            "/mybucket/mykey",
            &addr,
            &body,
            &[
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                (
                    "x-amz-object-lock-retain-until-date",
                    "2099-01-01T00:00:00Z",
                ),
            ],
        );
        let request = format!(
            "PUT /mybucket/mykey HTTP/1.1\r\n\
Host: {addr}\r\n\
Authorization: {}\r\n\
x-amz-date: {}\r\n\
x-amz-content-sha256: {}\r\n\
x-amz-object-lock-mode: COMPLIANCE\r\n\
x-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z\r\n\
Content-Length: {TOTAL_BODY_BYTES}\r\n\
Connection: keep-alive\r\n\r\n",
            signed.authorization, signed.amz_date, signed.amz_content_sha256
        );
        let (response, bytes_sent) =
            denied_streaming_request_response(&addr, request, TOTAL_BODY_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 400"),
            "expected 400 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains(
                "Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters"
            ),
            "expected object-lock checksum requirement body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_BODY_BYTES,
            "server read the full object-lock checksum failure PUT body before responding: sent {bytes_sent} bytes"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "object-lock checksum failure PUT should not create a stream session"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn denied_streaming_post_policy_closes_before_full_body_is_sent() {
        const TOTAL_FILE_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let fields = sign_post_policy_fields(
            "mybucket",
            "mykey",
            &[r#"{"Content-Type":"text/plain"}"#],
            &[("Content-Type", "image/png")],
        );
        let (content_type, prefix, suffix) = build_streaming_multipart_parts(&fields, "test.txt");
        let content_length = prefix.len() + TOTAL_FILE_BYTES + suffix.len();
        let request = format!(
            "POST /mybucket HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Type: {content_type}\r\n\
Content-Length: {content_length}\r\n\
Connection: keep-alive\r\n\r\n"
        );
        let (response, bytes_sent) =
            denied_streaming_multipart_request_response(&addr, request, prefix, TOTAL_FILE_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 403"),
            "expected 403 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("<Code>AccessDenied</Code>"),
            "expected AccessDenied body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_FILE_BYTES,
            "server read the full denied POST body before responding: sent {bytes_sent} bytes"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "policy-denied POST should not create a stream session"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_post_content_length_range_max_abort_closes_before_full_body_is_sent() {
        const TOTAL_FILE_BYTES: usize = 256 * 1024;

        let tmp = test_util::tempdir();
        let frontend = setup_frontend(tmp.path());
        create_test_bucket(&frontend, "mybucket");
        let (addr, _guard) = start_test_server(Arc::clone(&frontend)).await;

        let fields = sign_post_policy_fields(
            "mybucket",
            "mykey",
            &[r#"["content-length-range",0,1024]"#],
            &[],
        );
        let (content_type, prefix, suffix) = build_streaming_multipart_parts(&fields, "test.txt");
        let content_length = prefix.len() + TOTAL_FILE_BYTES + suffix.len();
        let request = format!(
            "POST /mybucket HTTP/1.1\r\n\
Host: {addr}\r\n\
Content-Type: {content_type}\r\n\
Content-Length: {content_length}\r\n\
Connection: keep-alive\r\n\r\n"
        );
        let (response, bytes_sent) =
            denied_streaming_multipart_request_response(&addr, request, prefix, TOTAL_FILE_BYTES);

        assert!(
            response.starts_with("HTTP/1.1 400"),
            "expected 400 status, got: {}",
            response.lines().next().unwrap_or("")
        );
        assert!(
            response.contains("content-length-range"),
            "expected content-length-range failure body, got: {response}"
        );
        assert!(
            response.to_ascii_lowercase().contains("connection: close"),
            "expected Connection: close header, got: {response}"
        );
        assert!(
            bytes_sent < TOTAL_FILE_BYTES,
            "server read the full over-max POST body before responding: sent {bytes_sent} bytes"
        );
        assert_eq!(
            storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster,)
                .unwrap(),
            0,
            "over-max POST should not leak a stream session"
        );
    }
}
