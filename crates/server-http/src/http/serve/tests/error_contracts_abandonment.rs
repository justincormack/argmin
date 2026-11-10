// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_direct_put_nested_abandonment_budget_retains_mutation_and_observation() {
    use storage::test_support::{
        self as support, DirectPutRetryWorkTestPoint as R, PutWorkflowTestPoint as P,
    };
    for mutation in [false, true] {
        for conditional in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-abandonment-{mutation}-{conditional}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            let bytes = b"same bytes, different committed generation";
            let winner = || {
                frontend.handle_s3_request(
                    &contract_buffered_put("/contract-bucket/key", bytes, false),
                    &WireResponseIds::new("winner", host.as_str()),
                )
            };
            let seed = winner();
            assert_eq!(seed.status_code, 200);
            let etag = seed
                .headers
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case("etag"))
                .unwrap()
                .1
                .clone();
            let receipt = support::observe_next_direct_put_attempt(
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
                P::DirectBeforeBuild,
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
            let (tx, rx) = std::sync::mpsc::channel();
            let observer = crate::http::contracts::testing::observe_host(&host, move |event| {
                let source = event.source.upgrade().unwrap();
                let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
                    panic!("lost actual abandonment-budget source");
                };
                let _ = tx.send((
                    failure.storage_cause(),
                    failure.publication_knowledge(),
                    failure.diagnostic_cause_chain(),
                    event,
                ));
            });
            let released = observer.next_mapped_release();
            let conditions = if conditional {
                vec![("if-match", etag.as_str())]
            } else {
                vec![]
            };
            let request = contract_buffered_put_headers(
                "/contract-bucket/key",
                b"unpublished contender",
                &conditions,
            );
            let trace = crate::http::new_request_trace_context();
            let ids = WireResponseIds::new(trace.request_id(), host.as_str());
            let owner = Arc::clone(&frontend);
            let worker =
                tokio::task::spawn_blocking(move || owner.handle_s3_request(&request, &ids));
            entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            assert!(receipt.staging_observed().unwrap());
            if mutation {
                assert_eq!(winner().status_code, 200);
                armed.store(true, Ordering::SeqCst);
                release_tx.send(()).unwrap();
                entered_rx
                    .recv_timeout(Duration::from_secs(30))
                    .expect("fresh changed-generation candidate passed same If-Match");
            }
            // Invalidate the evaluated authorization snapshot without changing
            // object generation or ETag. This also supplies the no-mutation
            // control: tag-only invalidation must not mint conflict evidence.
            let tagged = frontend.handle_s3_request(&contract_buffered_put(
                "/contract-bucket/key?tagging",
                b"<Tagging><TagSet><Tag><Key>scope</Key><Value>changed</Value></Tag></TagSet></Tagging>",
                false,
            ), &WireResponseIds::new("tagging", host.as_str()));
            assert_eq!(tagged.status_code, 200);
            // Install a real, unrelated pending PUT. Its owner remains blocked
            // before apply while the contender's abandonment reply is lost.
            let (pending_tx, pending_rx) = std::sync::mpsc::channel();
            let (apply_tx, apply_rx) = std::sync::mpsc::channel::<()>();
            let apply_rx = Mutex::new(apply_rx);
            let apply = frontend.test_storage_cluster.test_put_workflow_action(
                P::ObjectBeforeApply,
                Arc::new(move || {
                    pending_tx.send(()).unwrap();
                    apply_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                    false
                }),
            );
            let other_frontend = Arc::clone(&frontend);
            let other_ids = WireResponseIds::new("other", host.as_str());
            let other = tokio::task::spawn_blocking(move || {
                other_frontend.handle_s3_request(
                    &contract_buffered_put(
                        "/contract-bucket/other",
                        b"unrelated committed bytes",
                        false,
                    ),
                    &other_ids,
                )
            });
            pending_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            let fault =
                support::fail_direct_put_abandoned_log_inspection(&frontend.test_storage_cluster);
            let limit = frontend
                .test_storage_cluster
                .test_limit_direct_put_retry_work(R::AbandonmentObservation);
            let (classified_tx, classified_rx) = std::sync::mpsc::channel();
            let (cleanup_tx, cleanup_rx) = std::sync::mpsc::channel::<()>();
            let cleanup_rx = Mutex::new(cleanup_rx);
            let classification = frontend.test_storage_cluster.test_put_workflow_action(
                P::AbandonmentClassified,
                Arc::new(move || {
                    classified_tx.send(()).unwrap();
                    cleanup_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                    false
                }),
            );
            release_tx.send(()).unwrap();
            classified_rx
                .recv_timeout(Duration::from_secs(30))
                .expect("real exhausted abandonment observation classified NotPublished");
            // Classification is authoritative before settlement; caller cleanup
            // waits until the other command has actually retired its slot.
            apply_tx.send(()).unwrap();
            assert_eq!(other.await.unwrap().status_code, 200);
            drop(apply);
            cleanup_tx.send(()).unwrap();
            let response = worker.await.unwrap();
            let (cause, publication, diagnostic, event) = rx.try_recv().unwrap();
            assert_eq!(event.stage, "Execution");
            assert_eq!(
                event.profile,
                format!("Put {{ conditional: {conditional}, body: Buffered }}")
            );
            assert_eq!(
                publication,
                storage::PutPublicationKnowledge::PublicationExcluded
            );
            assert_eq!(
                cause,
                if mutation {
                    storage::StorageExecutionCause::ObservedObjectMutation {
                        work_exhausted: true,
                    }
                } else {
                    storage::StorageExecutionCause::Pressure(
                        storage::StoragePressureCause::RetryWorkExhausted,
                    )
                }
            );
            assert!(diagnostic.contains("metadata_command_retry_work_exhausted"));
            assert!(
                diagnostic.contains(">retry_observation>store_rpc_transport_failure"),
                "original abandonment reply loss missing: {diagnostic}"
            );
            assert_eq!(
                diagnostic.contains("observed_put_mutation_conflict"),
                mutation
            );
            let response = contract_collect_buffered_put(response, trace, &host).await;
            if mutation && conditional {
                assert_eq!(response.status, 409);
                let request_id = response.assert_xml_headers(&host, None);
                assert_eq!(response.body, format!("<Error><Code>ConditionalRequestConflict</Code><Message>The conditional request cannot succeed due to a conflicting operation against this resource.</Message><Key>key</Key><Condition>If-Match</Condition><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"));
            } else {
                assert_contract_retry_pressure_wire(response, &host);
            }
            released.await.unwrap();
            assert!(event.source.upgrade().is_none());
            assert!(receipt.caller_resources_cleaned().unwrap());
            drop(classification);
            drop(limit);
            drop(fault);
            drop(build);
            drop(observer);
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let readback = ContractWireResponse::from_wire(&send_raw_http_request(
                &addr,
                &contract_signed_get(&addr, &[]),
                b"",
            ));
            assert_eq!(readback.status, 200);
            assert_eq!(readback.body.as_bytes(), bytes);
            let signed = sign_headers("GET", "/contract-bucket/other", &addr, b"", &[]);
            let request = format!("GET /contract-bucket/other HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256);
            let other =
                ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, b""));
            assert_eq!(other.status, 200);
            assert_eq!(other.body, "unrelated committed bytes");
        }
    }
}
