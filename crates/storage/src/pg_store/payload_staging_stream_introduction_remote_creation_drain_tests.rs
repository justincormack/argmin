// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn staging_stream_introduction_remote_creation_drain_resumes_and_reinspects() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for remote in [0, 2] {
                let mut i = fixture_with_remotes(target.clone(), [(4, tls), (remote, !tls)]);
                seed(&i);
                let id = i.f.context.id();
                let contender_session = i.request.session_id.clone();
                i.request.session_id = crate::tests::stream_session_id("intro-waiter");
                with_pg(&i, |pg| {
                    let command = i.f.context.encode_command().unwrap();
                    let context = ContextualCommand::decode_command(
                        command.bytes(),
                        command.checksum_crc64(),
                        &topology(),
                    )
                    .unwrap();
                    complete_pending::install(&mut context.into_submission(), pg).unwrap();
                });
                let primary = i.f.remote(NodeId::new(4)).unwrap();
                let replica = i.f.remote(NodeId::new(remote)).unwrap();
                let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                let admission = i.f.handle.admit_current_route().unwrap();
                let baseline = reservations(&i);
                let part = i.upload.is_some();
                assert!(baseline.iter().any(|row| i.proof.matches_record(row)));
                with_scope(&i, &admission, |scope| {
                    let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                    let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                    let shadows = i.f.shadows();
                    let before = i.f.observe();
                    let held = reservations(&i);
                    let expected = held.iter().filter(|row| !part || !i.proof.matches_record(row)).cloned().collect::<Vec<_>>();
                    assert_eq!(held.len(), baseline.len() + 1);
                    let captured = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap();
                    let (captured, error) = captured.into_remote_drain(&[]).err().expect("missing replica must not select a shadow");
                    assert!(error.to_string().contains("remote"), "{error}");
                    assert!(i.f.observe() == before);
                    let drain = captured.into_remote_drain(&[&*replica.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                    let mut applied = Vec::new();
                    let failure = drain.test_finish_remote(|phase, point| {
                        if (phase, point) == ("application", "after") {
                            let expected_node = [0, 4, 1, 2, 3][applied.len()];
                            let node = i.f.node(NodeId::new(expected_node));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            assert_eq!(pg.metadata_command_replica_state().unwrap().applied_log_index, id.log_index().get());
                            applied.push(expected_node);
                        }
                        if (phase, point) == ("retirement", "before") {
                            return Err(StoreError::RouteCapabilitySubjectMismatch { operation: "pause remote creation retirement" });
                        }
                        Ok(())
                    }).err().expect("pause before retirement");
                    assert_eq!(applied, [0, 4, 1, 2, 3]);
                    assert!(failure.error().to_string().contains("pause remote creation retirement"));
                    assert_eq!(reservations(&i), expected);
                    assert!(i.f.shadows() == shadows);
                    let mut retirement = Vec::new();
                    let ready = failure.test_retry_remote(|phase, point| {
                        assert_eq!(phase, "retirement", "must not repeat confirmed work");
                        retirement.push(point);
                        Ok(())
                    }).unwrap_or_else(|failure| panic!("{}", failure.error()));
                    assert_eq!(retirement, ["before", "after"]);
                    assert!(with_pg(&i, |pg| complete_pending::observe(pg).iter().all(Vec::is_empty)));
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        assert!(pg.get_stream_upload(&contender_session).is_ok());
                        assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                    }
                    let settled = i.f.observe();
                    let mut decisions = 0;
                    let result = ready.prepare_if(None, |snapshot| {
                        decisions += 1;
                        match snapshot {
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => {
                                assert!(!part);
                                assert!(current.is_none());
                            }
                            crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, .. } => {
                                assert_eq!(Some(upload), i.upload.as_ref());
                            }
                        }
                        Err::<(), _>("decline after fresh reinspection")
                    }).unwrap();
                    assert!(matches!(result, Err("decline after fresh reinspection")));
                    assert_eq!(decisions, 1);
                    assert!(i.f.observe() == settled);
                    assert_eq!(reservations(&i), expected);
                    assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                    Ok(())
                }).unwrap().unwrap();
                assert_eq!(
                    reservations(&i),
                    baseline
                        .into_iter()
                        .filter(|row| !part || !i.proof.matches_record(row))
                        .collect::<Vec<_>>()
                );
            }
        }
    }
}
