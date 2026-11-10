// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_direct_put_same_etag_mutation_survives_later_retry_work_exits() {
    use storage::test_support::{DirectPutRetryWorkTestPoint as Point, PutWorkflowTestPoint};
    for point in [
        Point::Contention,
        Point::LoopCheck,
        Point::Observation,
        Point::PendingDrain,
        Point::PendingInstall,
    ] {
        for conditional in [false, true] {
            for observed_mutation in [true, false] {
                if !observed_mutation && !matches!(point, Point::PendingInstall) {
                    continue;
                }
                let tmp = test_util::tempdir();
                let mut frontend = setup_frontend(tmp.path());
                let host =
                    format!("contract-mutation-retry-{point:?}-{conditional}-{observed_mutation}");
                Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
                create_test_bucket(&frontend, "contract-bucket");
                let path = "/contract-bucket/key";
                let winner_bytes = b"same content, distinct committed generations";
                let put_winner = || {
                    let request = contract_buffered_put(path, winner_bytes, false);
                    frontend
                        .handle_s3_request(&request, &WireResponseIds::new("winner", host.as_str()))
                };
                let seed = put_winner();
                assert_eq!(seed.status_code, 200);
                let etag = seed
                    .headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case("etag"))
                    .unwrap()
                    .1
                    .clone();
                let attempt = storage::test_support::observe_next_direct_put_attempt(
                    &frontend.test_storage_cluster,
                    storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
                    storage::ObjectKey::try_from("key".to_string()).unwrap(),
                );
                let armed = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let pause = Arc::clone(&armed);
                let (entered_tx, entered_rx) = std::sync::mpsc::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let release_rx = Mutex::new(release_rx);
                let build = frontend.test_storage_cluster.test_put_workflow_action(
                    PutWorkflowTestPoint::DirectBeforeBuild,
                    Arc::new(move || {
                        if pause.swap(false, Ordering::SeqCst) {
                            entered_tx.send(()).unwrap();
                            release_rx
                                .lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(30))
                                .unwrap();
                        }
                        false
                    }),
                );
                let (observed_tx, observed_rx) = std::sync::mpsc::channel();
                let _observer =
                    crate::http::contracts::testing::observe_host(&host, move |event| {
                        let facts = {
                            let source = event.source.upgrade().unwrap();
                            let server_core::error::ServerError::Execution(failure) =
                                source.as_ref()
                            else {
                                panic!("lost actual retry source");
                            };
                            (
                                failure.storage_cause(),
                                failure.publication_knowledge(),
                                failure.diagnostic_cause_chain(),
                            )
                        };
                        let _ = observed_tx.send((event, facts));
                    });
                let conditions = if conditional {
                    vec![("if-match", etag.as_str())]
                } else {
                    vec![]
                };
                let request = contract_buffered_put_headers(
                    path,
                    b"contender must remain unpublished",
                    &conditions,
                );
                let trace = crate::http::new_request_trace_context();
                let ids = WireResponseIds::new(trace.request_id(), host.as_str());
                let worker_frontend = Arc::clone(&frontend);
                let worker = tokio::task::spawn_blocking(move || {
                    worker_frontend.handle_s3_request(&request, &ids)
                });
                entered_rx
                    .recv_timeout(Duration::from_secs(30))
                    .expect("first actual candidate passed its predicate");
                assert!(
                    attempt.staging_observed().unwrap(),
                    "actual contender staging must exist before invalidation"
                );
                if observed_mutation {
                    let winner = put_winner();
                    assert_eq!(winner.status_code, 200);
                    assert!(winner
                        .headers
                        .iter()
                        .any(|(name, value)| name.eq_ignore_ascii_case("etag") && value == &etag));
                    armed.store(true, Ordering::SeqCst);
                    release_tx.send(()).unwrap();
                    entered_rx
                        .recv_timeout(Duration::from_secs(30))
                        .expect("fresh changed-generation candidate still passes same If-Match");
                }
                let held = matches!(point, Point::PendingDrain).then(|| {
                    storage::test_support::hold_direct_put_terminal_cleanup(
                        &frontend.test_storage_cluster,
                        storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
                        storage::ObjectKey::try_from("key".to_string()).unwrap(),
                    )
                });
                if matches!(point, Point::PendingInstall) {
                    storage::test_support::reject_next_direct_put_pending_insert(
                        &frontend.test_storage_cluster,
                        &storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
                        &storage::ObjectKey::try_from("key".to_string()).unwrap(),
                    )
                    .unwrap();
                } else {
                    let winner = put_winner();
                    assert_eq!(winner.status_code, 200);
                    assert!(winner
                        .headers
                        .iter()
                        .any(|(name, value)| name.eq_ignore_ascii_case("etag") && value == &etag));
                }
                // Exhaust a later real boundary, not the changed-snapshot exit.
                let (drain_tx, drain_rx) = std::sync::mpsc::channel();
                let (drain_release, drain_wait) = std::sync::mpsc::channel::<()>();
                let drain_wait = Mutex::new(drain_wait);
                let limit = if matches!(point, Point::PendingDrain) {
                    frontend
                        .test_storage_cluster
                        .test_limit_direct_put_retry_work_with_action(
                            point,
                            Arc::new(move || {
                                drain_tx.send(()).unwrap();
                                drain_wait
                                    .lock()
                                    .unwrap()
                                    .recv_timeout(Duration::from_secs(30))
                                    .unwrap();
                            }),
                        )
                } else {
                    frontend
                        .test_storage_cluster
                        .test_limit_direct_put_retry_work(point)
                };
                let snapshot_fault = matches!(point, Point::Observation).then(|| {
                    storage::test_support::fail_direct_put_snapshot_reads_with_contention(
                        &frontend.test_storage_cluster,
                    )
                });
                release_tx.send(()).unwrap();
                if let Some(held) = held {
                    drain_rx
                        .recv_timeout(Duration::from_secs(30))
                        .expect("actual deferred drain after established mutation");
                    held.settle().unwrap();
                    drain_release.send(()).unwrap();
                }
                let response = worker.await.unwrap();
                let (event, (cause, publication, diagnostic)) = observed_rx
                    .try_recv()
                    .expect("actual late retry failure reached central mapper");
                assert_eq!(
                    event.profile,
                    format!("Put {{ conditional: {conditional}, body: Buffered }}")
                );
                assert_eq!(event.stage, "Execution");
                assert_eq!(
                    cause,
                    if observed_mutation {
                        storage::StorageExecutionCause::ObservedObjectMutation {
                            work_exhausted: true,
                        }
                    } else {
                        storage::StorageExecutionCause::Pressure(
                            storage::StoragePressureCause::RetryWorkExhausted,
                        )
                    }
                );
                assert_eq!(
                    publication,
                    storage::PutPublicationKnowledge::PublicationExcluded
                );
                assert!(
                    diagnostic.contains("metadata_command_retry_work_exhausted"),
                    "actual budget source lost: {diagnostic}"
                );
                assert_eq!(
                    diagnostic.contains("observed_put_mutation_conflict"),
                    observed_mutation
                );
                if !matches!(point, Point::LoopCheck) {
                    assert!(diagnostic.contains(">retry_observation>"));
                }
                let response = contract_collect_buffered_put(response, trace, &host).await;
                if conditional && observed_mutation {
                    assert_eq!(event.identity, "ConditionalConflict");
                    assert_eq!(response.status, 409);
                    let request_id = response.assert_xml_headers(&host, None);
                    assert_eq!(response.body, format!("<Error><Code>ConditionalRequestConflict</Code><Message>The conditional request cannot succeed due to a conflicting operation against this resource.</Message><Key>key</Key><Condition>If-Match</Condition><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"));
                } else {
                    assert_eq!(event.identity, "ExecutionPressure");
                    assert_contract_retry_pressure_wire(response, &host);
                }
                assert!(event.source.upgrade().is_none());
                assert!(attempt.caller_resources_cleaned().unwrap(), "actual contender shard rows/files, generation and bucket reservations must be gone");
                drop(snapshot_fault);
                drop(limit);
                drop(build);
                assert_eq!(
                    storage::test_support::stream_upload_session_count(
                        &frontend.test_storage_cluster
                    )
                    .unwrap(),
                    0
                );
                let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
                let readback = ContractWireResponse::from_wire(&send_raw_http_request(
                    &addr,
                    &contract_signed_get(&addr, &[]),
                    b"",
                ));
                assert_eq!(readback.status, 200);
                assert_eq!(readback.body.as_bytes(), winner_bytes);
            }
        }
    }
}
