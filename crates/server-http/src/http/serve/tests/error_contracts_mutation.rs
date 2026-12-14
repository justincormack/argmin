// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_observed_mutation_and_excluded_publication_is_409_only_for_actual_conditional_profile(
) {
    use server_core::error::{ExecutionCause, UnconditionalCause};
    use storage::test_support::PutWorkflowTestPoint as Point;
    for streaming in [false, true] {
        for conditional in [false, true] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-mutation-{streaming}-{conditional}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let wait = Mutex::new(wait);
            let first = std::sync::atomic::AtomicBool::new(true);
            let before = frontend.test_storage_cluster.test_put_workflow_action(
                if streaming {
                    Point::StreamBeforeBuild
                } else {
                    Point::DirectBeforeBuild
                },
                Arc::new(move || {
                    if first.swap(false, Ordering::SeqCst) {
                        ready_tx.send(()).unwrap();
                        let _ = wait.lock().unwrap().recv();
                    }
                    false
                }),
            );
            let snapshots = Arc::new(AtomicUsize::new(0));
            let snapshot_count = Arc::clone(&snapshots);
            let after = frontend.test_storage_cluster.test_put_workflow_action(
                if streaming {
                    Point::StreamSnapshotLoaded
                } else {
                    Point::DirectSnapshotLoaded
                },
                Arc::new(move || {
                    // The buffered winner uses a different workflow from a streaming
                    // contender. These are completed snapshot observations, not a
                    // timer or a caller-supplied conflict classification.
                    snapshot_count.fetch_add(1, Ordering::SeqCst) + 1
                        == if streaming { 2 } else { 3 }
                }),
            );
            let (observed_tx, observed_rx) = std::sync::mpsc::channel();
            let observer = crate::http::contracts::testing::observe_host(&host, move |event| {
                let facts = {
                    let source = event
                        .source
                        .upgrade()
                        .expect("mapping owns source during callback");
                    let server_core::error::ServerError::Execution(failure) = source.as_ref()
                    else {
                        panic!("expected actual execution failure");
                    };
                    (
                        failure.cause(),
                        failure.storage_cause(),
                        failure.publication_knowledge(),
                        failure
                            .conditional_subject()
                            .map(|(key, condition)| (key.to_string(), condition.to_string())),
                    )
                };
                let conflict = (event.identity == "ConditionalConflict")
                    .then(|| event.source.upgrade().unwrap());
                let _ = observed_tx.send((event, facts, conflict));
            });
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let path = "/contract-bucket/key";
            // Cross the real ingest segment boundary so socket streaming
            // reaches durable stream finalization, not its small-body direct-PUT
            // optimization. The buffered dispatcher still exercises direct PUT.
            let payload: Arc<[u8]> = Arc::from(vec![
                b'c';
                if streaming {
                    storage::INTERNAL_SEGMENT_SIZE + 17
                } else {
                    37
                }
            ]);
            let worker = if streaming {
                let extras = if conditional {
                    vec![("if-none-match", "*")]
                } else {
                    vec![]
                };
                let signed = sign_headers("PUT", path, &addr, &payload, &extras);
                let condition = if conditional {
                    "If-None-Match: *\r\n"
                } else {
                    ""
                };
                let request = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                let addr = addr.clone();
                tokio::spawn(async move {
                    let raw = tokio::task::spawn_blocking(move || {
                        send_raw_http_request_until_transport_end(&addr, &request, &payload)
                    })
                    .await
                    .unwrap();
                    ContractWireResponse::from_wire(std::str::from_utf8(&raw).unwrap())
                })
            } else {
                let request = contract_buffered_put(path, &payload, conditional);
                let frontend = Arc::clone(&frontend);
                tokio::spawn(async move {
                    let response =
                        tokio::task::spawn_blocking(move || frontend.handle_s3_request(request))
                            .await
                            .unwrap();
                    contract_collect_buffered_put(response).await
                })
            };
            tokio::task::spawn_blocking(move || ready_rx.recv_timeout(Duration::from_secs(30)))
                .await.unwrap()
                .unwrap_or_else(|error| panic!("actual first predicate accepted before contender build (streaming={streaming}, conditional={conditional}): {error:?}"));
            let winner = contract_buffered_put(path, b"real committed winner", false);
            assert_eq!(frontend.handle_s3_request(winner).status_code, 200);
            drop(release);
            let response = worker.await.unwrap();
            let (event, (cause, storage_cause, publication, subject), conflict) = observed_rx
                .try_recv()
                .expect("actual observed mutation maps once");
            assert_eq!(
                event.profile,
                format!(
                    "Put {{ conditional: {conditional}, body: {} }}",
                    if streaming { "Streaming" } else { "Buffered" }
                )
            );
            assert_eq!(event.stage, "Execution");
            assert_eq!(event.channel, "OrdinaryXml");
            assert_eq!(
                storage_cause,
                storage::StorageExecutionCause::ObservedObjectMutation {
                    work_exhausted: true
                }
            );
            assert_eq!(
                publication,
                storage::PutPublicationKnowledge::PublicationExcluded
            );
            if conditional {
                let ExecutionCause::ConditionalConflict(proof) = cause else {
                    panic!("conditional mutation lost its conflict proof");
                };
                assert_eq!(proof.subject(), ("key", "If-None-Match"));
                assert_eq!(event.identity, "ConditionalConflict");
                assert_eq!(
                    subject,
                    Some(("key".to_string(), "If-None-Match".to_string()))
                );
                assert_eq!(response.status, 409);
                let request_id = response.assert_xml_headers(&host, None);
                assert_eq!(response.body, format!("<Error><Code>ConditionalRequestConflict</Code><Message>The conditional request cannot succeed due to a conflicting operation against this resource.</Message><Key>key</Key><Condition>If-None-Match</Condition><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"));
            } else {
                assert_eq!(cause, ExecutionCause::Common(UnconditionalCause::Pressure));
                assert_eq!(event.identity, "ExecutionPressure");
                assert_eq!(subject, None);
                assert_contract_retry_pressure_wire(response, &host);
            }
            drop(before);
            drop(after);
            if let Some(conflict) = conflict {
                // The same conditional PUT now fails against the committed
                // winner. Replaying its predecessor's 409 must fail closed.
                observer.use_production_policy();
                observer.replace_next_execution_source(conflict);
                let next = contract_buffered_put(path, b"later writer", true);
                let replay = contract_collect_buffered_put(frontend.handle_s3_request(next)).await;
                assert_contract_opaque_invariant(&replay, &host);
                let (rejected, _, _) = observed_rx.try_recv().unwrap();
                assert_eq!(rejected.identity, "InvariantInternal");
                assert!(std::sync::Weak::ptr_eq(&rejected.source, &event.source));
            }
            assert!(
                event.source.upgrade().is_none(),
                "the original failure must be released after delivery and replay"
            );
            assert_eq!(
                snapshots.load(Ordering::SeqCst),
                if streaming { 2 } else { 3 }
            );
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
            let readback = ContractWireResponse::from_wire(&raw);
            assert_eq!(readback.status, 200);
            assert_eq!(readback.body, "real committed winner");
        }
    }
}
