// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_uncertain_and_recovery_owned_work_keeps_exact_command_and_resources() {
    use storage::test_support::{self as support, PutWorkflowTestPoint as P};
    for streaming in [false, true] {
        for conditional in [false, true] {
            for unconfirmed in [false, true] {
                let tmp = test_util::tempdir();
                let mut frontend = setup_frontend(tmp.path());
                let host =
                    format!("contract-owned-recovery-{streaming}-{conditional}-{unconfirmed}");
                Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
                create_test_bucket(&frontend, "contract-bucket");
                let receipt = support::observe_pending_put_recovery(
                    &frontend.test_storage_cluster,
                    storage::BucketName::try_from("contract-bucket".to_string()).unwrap(),
                    storage::ObjectKey::try_from("key".to_string()).unwrap(),
                );
                // Only expire real owner-local work/confirmation deadlines.
                // The production owner derives publication knowledge by querying
                // and trying to abandon the actual installed command.
                let installed = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let mark_installed = Arc::clone(&installed);
                let apply = frontend.test_storage_cluster.test_put_workflow_action(
                    P::ObjectBeforeApply,
                    Arc::new(move || {
                        mark_installed.store(true, Ordering::SeqCst);
                        true
                    }),
                );
                let confirmation = frontend.test_storage_cluster.test_put_workflow_action(
                    if unconfirmed {
                        P::ObjectBeforeAbandon
                    } else {
                        P::ObjectBeforeConfirmation
                    },
                    Arc::new(|| true),
                );
                let snapshot_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count = Arc::clone(&snapshot_calls);
                let after_install = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count_after_install = Arc::clone(&after_install);
                let snapshot = frontend.test_storage_cluster.test_put_workflow_action(
                    if streaming {
                        P::StreamSnapshotLoaded
                    } else {
                        P::DirectSnapshotLoaded
                    },
                    Arc::new(move || {
                        count.fetch_add(1, Ordering::SeqCst);
                        if installed.load(Ordering::SeqCst) {
                            count_after_install.fetch_add(1, Ordering::SeqCst);
                        }
                        false
                    }),
                );
                let (tx, rx) = std::sync::mpsc::channel();
                let observer = crate::http::contracts::testing::observe_host(&host, move |event| {
                    let source = event.source.upgrade().unwrap();
                    let server_core::error::ServerError::Execution(failure) = source.as_ref()
                    else {
                        panic!(
                            "lost actual recovery knowledge: {}",
                            source.diagnostic_cause_chain()
                        );
                    };
                    let _ = tx.send((failure.cause(), failure.publication_knowledge(), event));
                });
                let released = observer.next_mapped_release();
                let payload = vec![
                    b'r';
                    if streaming {
                        storage::INTERNAL_SEGMENT_SIZE + 17
                    } else {
                        37
                    }
                ];
                let path = "/contract-bucket/key";
                let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
                let response = if streaming {
                    let conditions = if conditional {
                        vec![("if-none-match", "*")]
                    } else {
                        vec![]
                    };
                    let signed = sign_headers("PUT", path, &addr, &payload, &conditions);
                    let condition = if conditional {
                        "If-None-Match: *\r\n"
                    } else {
                        ""
                    };
                    let request = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{condition}Content-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                    ContractWireResponse::from_wire(&send_raw_http_request(
                        &addr, &request, &payload,
                    ))
                } else {
                    let request = contract_buffered_put(path, &payload, conditional);
                    let trace = crate::http::new_request_trace_context();
                    let ids = WireResponseIds::new(trace.request_id(), host.as_str());
                    contract_collect_buffered_put(
                        frontend.handle_s3_request(&request, &ids),
                        trace,
                        &host,
                    )
                    .await
                };
                assert_eq!(response.status, 500);
                let request_id = response.assert_xml_headers(&host, None);
                assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>{path}</Resource><RequestId>{request_id}</RequestId></Error>"));
                let (cause, publication, event) = rx
                    .try_recv()
                    .expect("actual recovery owner failure mapping");
                assert_eq!(event.stage, "Execution");
                assert_eq!(
                    event.profile,
                    format!(
                        "Put {{ conditional: {conditional}, body: {} }}",
                        if streaming { "Streaming" } else { "Buffered" }
                    )
                );
                assert_eq!(event.identity, "ExecutionInternal");
                assert_eq!(
                    publication,
                    if unconfirmed {
                        storage::PutPublicationKnowledge::OutcomeUnconfirmed
                    } else {
                        storage::PutPublicationKnowledge::RecoveryOwned
                    }
                );
                assert_eq!(
                    cause,
                    if unconfirmed {
                        server_core::error::ExecutionCause::OutcomeUnconfirmed
                    } else {
                        server_core::error::ExecutionCause::RecoveryPending
                    }
                );
                released.await.unwrap();
                assert!(event.source.upgrade().is_none());
                assert!(receipt.durable_work_retained().unwrap(), "response/caller cancellation must not remove recovery-owned pending work, shard rows/files or reservations");
                let calls_before_recovery = snapshot_calls.load(Ordering::SeqCst);
                assert!(calls_before_recovery > 0);
                assert_eq!(
                    after_install.load(Ordering::SeqCst),
                    0,
                    "{host}: snapshot after installed command"
                );
                drop(confirmation);
                drop(apply);
                receipt.settle().unwrap();
                assert_eq!(
                    snapshot_calls.load(Ordering::SeqCst),
                    calls_before_recovery,
                    "exact-command recovery must not reevaluate request conditions"
                );
                drop(snapshot);
                drop(observer);
                assert_eq!(
                    support::stream_upload_session_count(&frontend.test_storage_cluster).unwrap(),
                    0
                );
                let readback = ContractWireResponse::from_wire(&send_raw_http_request(
                    &addr,
                    &contract_signed_get(&addr, &[]),
                    b"",
                ));
                assert_eq!(readback.status, 200);
                assert_eq!(readback.body.as_bytes(), &payload);
            }
        }
    }
}

#[test]
fn stale_put_observation_cannot_settle_a_later_put_to_the_same_key() {
    let tmp = test_util::tempdir();
    let frontend = setup_frontend(tmp.path());
    create_test_bucket(&frontend, "contract-bucket");
    let cluster = &frontend.test_storage_cluster;
    let bucket = storage::BucketName::try_from("contract-bucket".to_string()).unwrap();
    let key = storage::ObjectKey::try_from("key".to_string()).unwrap();
    let put = |request_id, payload: &[u8]| {
        let request = contract_buffered_put("/contract-bucket/key", payload, false);
        let ids = WireResponseIds::new(request_id, "host-id");
        assert_eq!(frontend.handle_s3_request(&request, &ids).status_code, 200);
    };

    let stale =
        storage::test_support::observe_pending_put_recovery(cluster, bucket.clone(), key.clone());
    put("first", b"first");
    let current = storage::test_support::hold_direct_put_terminal_cleanup(cluster, bucket, key);
    put("second", b"second");
    let rejection = stale.settle().expect_err("stale receipt entered recovery");
    assert!(
        matches!(
            rejection,
            storage::test_support::TestPutSettlementError::PendingCommandChanged
        ),
        "expected rejection before recovery, got {rejection:?}"
    );
    // Only the second receipt can release this slot and its reservations.
    current.settle().unwrap();
}
