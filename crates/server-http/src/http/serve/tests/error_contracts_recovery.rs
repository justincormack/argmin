// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_uncertain_and_recovery_owned_work_keeps_exact_command_and_resources() {
    use server_core::error::{ExecutionCause, UnconditionalCause};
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
                let evaluation_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count = Arc::clone(&evaluation_calls);
                let after_install = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let count_after_install = Arc::clone(&after_install);
                let evaluation = frontend.test_storage_cluster.test_put_workflow_action(
                    if streaming {
                        P::StreamEvaluation
                    } else {
                        P::DirectEvaluation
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
                    contract_collect_buffered_put(frontend.handle_s3_request(request)).await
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
                        ExecutionCause::Common(UnconditionalCause::OutcomeUnconfirmed)
                    } else {
                        ExecutionCause::Common(UnconditionalCause::RecoveryPending)
                    }
                );
                released.await.unwrap();
                assert!(event.source.upgrade().is_none());
                assert!(receipt.durable_work_retained().unwrap(), "response/caller cancellation must not remove recovery-owned pending work, shard rows/files or reservations");
                let calls_before_recovery = evaluation_calls.load(Ordering::SeqCst);
                assert!(calls_before_recovery > 0);
                assert_eq!(
                    after_install.load(Ordering::SeqCst),
                    0,
                    "{host} evaluated conditions after installation"
                );
                drop(confirmation);
                drop(apply);
                receipt.settle().unwrap();
                assert_eq!(
                    evaluation_calls.load(Ordering::SeqCst),
                    calls_before_recovery,
                    "exact-command recovery must not reevaluate request conditions"
                );
                drop(evaluation);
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
    let put = |payload: &[u8]| {
        let request = contract_buffered_put("/contract-bucket/key", payload, false);
        assert_eq!(frontend.handle_s3_request(request).status_code, 200);
    };

    let stale =
        storage::test_support::observe_pending_put_recovery(cluster, bucket.clone(), key.clone());
    put(b"first");
    let current = storage::test_support::hold_direct_put_terminal_cleanup(cluster, bucket, key);
    put(b"second");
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

#[tokio::test(flavor = "multi_thread")]
async fn scoped_stream_put_remote_lost_install_reply_preserves_publication() {
    use storage::test_support::{PutWorkflowTestPoint as P, TestUnixPutCluster};
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum AtConfirmation {
        DeadlineExpired,
        StillPending,
        PublishedByContender,
    }
    for case in [
        AtConfirmation::DeadlineExpired,
        AtConfirmation::StillPending,
        AtConfirmation::PublishedByContender,
    ] {
        let unconfirmed = case == AtConfirmation::DeadlineExpired;
        let path = "/contract-bucket/key";
        let tmp = test_util::tempdir();
        let cluster = Arc::new(TestUnixPutCluster::new(tmp.path()));
        let mut frontend = setup_frontend_with_storage_handle(cluster.route_handle());
        let host = format!("contract-stream-lost-install-{case:?}");
        Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
        create_test_bucket(&frontend, "contract-bucket");
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        let (tx, rx) = std::sync::mpsc::channel();
        let observer = crate::http::contracts::testing::observe_host(&host, move |event| {
            if event.profile != "Put { conditional: true, body: Streaming }" {
                return;
            }
            let source = event.source.upgrade().unwrap();
            let server_core::error::ServerError::Execution(failure) = source.as_ref() else {
                panic!("lost stream installation source: {source:?}");
            };
            let _ = tx.send((event.identity, failure.publication_knowledge()));
        });
        // A stale snapshot can be retried before installation. The RPC fault
        // records the exact successful insert before surfacing the timeout.
        let before = Arc::new(AtomicUsize::new(0));
        let after = Arc::new(AtomicUsize::new(0));
        let pre_install = Arc::clone(&before);
        let post_install = Arc::clone(&after);
        let node = Arc::clone(&cluster);
        let evaluation = frontend.test_storage_cluster.test_put_workflow_action(
            P::StreamEvaluation,
            Arc::new(move || {
                if node.put_install_reply_lost() {
                    post_install.fetch_add(1, Ordering::SeqCst);
                } else {
                    pre_install.fetch_add(1, Ordering::SeqCst);
                }
                false
            }),
        );
        let contender = Arc::clone(&frontend);
        let confirmations = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&confirmations);
        let confirm = frontend.test_storage_cluster.test_put_workflow_action(
            P::ObjectBeforeConfirmation,
            Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                if case == AtConfirmation::PublishedByContender {
                    let request = contract_buffered_put(path, b"contender", true);
                    assert_eq!(contender.handle_s3_request(request).status_code(), 412);
                }
                unconfirmed
            }),
        );
        cluster.lose_next_put_install_reply();
        let response = contract_stream_pressure_put(&addr, true).await;
        drop(confirm);
        drop(observer);
        cluster.assert_put_install_reply_lost(unconfirmed);
        assert_eq!(confirmations.load(Ordering::SeqCst), 1);
        if unconfirmed {
            assert_eq!(response.status, 500, "{}", response.body);
            assert!(!response.headers.contains_key("retry-after"));
            let request_id = response.assert_xml_headers(&host, None);
            assert_eq!(response.body, format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message><Resource>{path}</Resource><RequestId>{request_id}</RequestId></Error>"));
            assert_eq!(
                rx.try_recv().unwrap(),
                (
                    "ExecutionInternal".to_owned(),
                    storage::PutPublicationKnowledge::OutcomeUnconfirmed
                )
            );
            assert_eq!(cluster.stream_upload_session_count(), 1);
        } else {
            assert_eq!(response.status, 200, "{}", response.body);
            assert!(rx.try_recv().is_err());
        }
        // Another conditional writer must observe the original publication,
        // including when it has to finish the retained command itself.
        let retry = contract_buffered_put(path, b"must not replace original", true);
        assert_eq!(frontend.handle_s3_request(retry).status_code(), 412);
        assert!(before.load(Ordering::SeqCst) > 0, "{case:?}");
        assert_eq!(after.load(Ordering::SeqCst), 0, "{case:?}");
        drop(evaluation);
        assert_eq!(cluster.stream_upload_session_count(), 0);
        let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        let readback = ContractWireResponse::from_wire(&read);
        assert_eq!(readback.status, 200);
        assert_eq!(readback.body.len(), storage::INTERNAL_SEGMENT_SIZE + 17);
        assert!(readback.body.bytes().all(|byte| byte == b'p'));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_remote_publication_between_confirmation_and_slot_read_preserves_payload() {
    use storage::test_support::{PutWorkflowTestPoint as P, TestUnixPutCluster};
    const PATH: &str = "/contract-bucket/key";
    for streaming in [false, true] {
        let tmp = test_util::tempdir();
        let cluster = TestUnixPutCluster::new(tmp.path());
        let frontend = setup_frontend_with_storage_handle(cluster.route_handle());
        create_test_bucket(&frontend, "contract-bucket");
        let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
        // Force buffered installation past its ordinary retry budget, into
        // the same bounded confirmation path used by the stream owner.
        let _expire = frontend
            .test_storage_cluster
            .test_put_workflow_action(P::DirectInstallUncertain, Arc::new(|| true));
        let contender = Arc::clone(&frontend);
        let target = addr.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let _publish = frontend.test_storage_cluster.test_put_workflow_action(
            P::PutAfterUnpublishedObservation,
            Arc::new(move || {
                assert_eq!(count.fetch_add(1, Ordering::SeqCst), 0);
                let request = contract_buffered_put(PATH, b"contender", true);
                assert_eq!(contender.handle_s3_request(request).status_code(), 412);
                // Read the small final segment while the original request
                // still has its bounded confirmation deadline.
                let get = if streaming {
                    contract_signed_get(&target, &[("range", "bytes=-17")])
                } else {
                    contract_signed_get(&target, &[])
                };
                let raw = send_raw_http_request(&target, &get, b"");
                let before = ContractWireResponse::from_wire(&raw);
                assert_eq!(before.status, if streaming { 206 } else { 200 });
                assert_eq!(
                    before.body,
                    if streaming {
                        "ppppppppppppppppp"
                    } else {
                        "original"
                    }
                );
                false
            }),
        );
        cluster.lose_next_put_install_reply();
        let response = if streaming {
            contract_stream_pressure_put(&addr, true).await
        } else {
            let request = contract_buffered_put(PATH, b"original", true);
            contract_collect_buffered_put(frontend.handle_s3_request(request)).await
        };
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        cluster.assert_put_install_reply_lost(false);
        let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
        let after = ContractWireResponse::from_wire(&raw);
        assert_eq!(
            after.status, 200,
            "streaming={streaming}, PUT={}, GET={}",
            response.status, after.body
        );
        if streaming {
            assert_eq!(after.body.len(), storage::INTERNAL_SEGMENT_SIZE + 17);
            assert!(after.body.bytes().all(|byte| byte == b'p'));
        } else {
            assert_eq!(after.body, "original");
        }
        assert_eq!(response.status, 200, "{}", response.body);
        assert_eq!(cluster.stream_upload_session_count(), 0);
    }
}
