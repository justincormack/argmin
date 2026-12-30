// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

async fn socket_recovery_count(metrics: &FrontendMetrics) -> usize {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut client, server) = tokio::net::UnixStream::pair().unwrap();
    let serve = serve_metrics_connection(server, metrics.clone());
    let request = async {
        client
            .write_all(b"GET /v1/metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let body = response.split_once("\r\n\r\n").unwrap().1;
        assert_eq!(body.lines().count(), 16);
        assert!(!body.contains("sensitive-"));
        body.lines()
            .find_map(|line| line.strip_prefix("metadata_command_recovery_flights_max "))
            .unwrap()
            .parse::<usize>()
            .unwrap()
    };
    tokio::join!(serve, request).1
}

// Hold an installed PUT on its normal apply path. The hook returns false
// after release so the write must still commit successfully.
async fn pause_metrics_put(
    writer: Arc<HttpFrontend>,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    use storage::test_support::PutWorkflowTestPoint;
    let (entered, mut ready) = tokio::sync::mpsc::unbounded_channel();
    let (release, resume) = std::sync::mpsc::channel();
    let resume = std::sync::Mutex::new(resume);
    let task = tokio::task::spawn_blocking(move || {
        let _hook = writer.test_storage_cluster.test_put_workflow_action(
            PutWorkflowTestPoint::ObjectBeforeApply,
            Arc::new(move || {
                entered.send(()).unwrap();
                resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(15))
                    .unwrap();
                false
            }),
        );
        put_test_object(
            &writer,
            "sensitive-bucket",
            "sensitive-key",
            b"sensitive-data",
        );
    });
    tokio::time::timeout(Duration::from_secs(10), ready.recv())
        .await
        .expect("PUT did not reach metadata apply")
        .expect("PUT exited before metadata apply");
    (release, task)
}

async fn metrics_pool(dir: &std::path::Path) -> (ServerGuard, FrontendMetrics, Arc<HttpFrontend>) {
    let route = test_storage_route_handle(
        storage::test_support::open_default_test_storage_cluster(dir),
    );
    let writer = setup_frontend_with_storage_handle(route.clone());
    create_test_bucket(&writer, "sensitive-bucket");
    let pool = (0..2)
        .map(|_| Arc::into_inner(setup_frontend_with_storage_handle(route.clone())).unwrap())
        .collect();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let config = ServeConfig {
        frontend_metrics: Some(tx),
        ..ServeConfig::default()
    };
    let server = ServerGuard(tokio::spawn(serve(listener, pool, 4, 1, config)));
    (server, rx.await.unwrap(), writer)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operational_socket_tracks_shared_and_independent_recovery_flights() {
    let tmp = test_util::tempdir();
    // Production requires one route-admission domain per listener. Each
    // pool has two workers and a separate writer outside HTTP admission.
    let (_a, a, first) = metrics_pool(&tmp.path().join("first")).await;
    let (_b, b, second) = metrics_pool(&tmp.path().join("second")).await;
    let counts = || async {
        [
            socket_recovery_count(&a).await,
            socket_recovery_count(&b).await,
        ]
    };
    assert_eq!(counts().await, [0, 0]);
    let (release_first, first_put) = pause_metrics_put(first).await;
    assert_eq!(counts().await, [1, 0]);
    let (release_second, second_put) = pause_metrics_put(second).await;
    assert_eq!(counts().await, [1, 1]);
    release_first.send(()).unwrap();
    first_put.await.unwrap();
    assert_eq!(counts().await, [0, 1]);
    release_second.send(()).unwrap();
    second_put.await.unwrap();
    assert_eq!(counts().await, [0, 0]);
}
