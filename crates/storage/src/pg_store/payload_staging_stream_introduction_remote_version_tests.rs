// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage_rpc::StorageRpcMessageKind as RpcKind;

fn reserve(i: &RemoteInputs, key: crate::ObjectKey) -> MetadataCommandEnvelope {
    MetadataCommandEnvelope::new(
        i.f.context.id(),
        MetadataCommandPayload::ReserveObjectVersion(
            crate::metadata_command::ReserveObjectVersionCommand::new(
                i.request.bucket.clone(),
                key,
                crate::VersionId::from_u64(17),
            ),
        ),
    )
}

fn install(i: &RemoteInputs, pending: MetadataCommandEnvelope) {
    let context = ContextualCommand::decode_field(pending, &[1, 0, 0], &topology()).unwrap();
    with_pg(i, |pg| {
        complete_pending::install(&mut context.into_submission(), pg).unwrap()
    });
}

#[test]
fn staging_stream_introduction_remote_version_rejects_crossed_pg_and_uncovered_family() {
    for crossed in [true, false] {
        let i = fixture(StagingTarget::StreamPut, crossed);
        seed(&i);
        let id = i.f.context.id();
        let pending = if crossed {
            let key = (0..1000)
                .map(|n| crate::ObjectKey::new(format!("crossed-remote-version-{n}")).unwrap())
                .find(|key| topology().object_pg_for(&i.request.bucket, key) != id.pg_id().get())
                .unwrap();
            reserve(&i, key)
        } else {
            let version = crate::VersionId::from_u64(42);
            seed_marker(&i, &i.request.key, version);
            let sequence = with_pg(&i, |pg| {
                pg.object_write_sequence(i.request.bucket.as_str(), i.request.key.as_str(), version)
                    .unwrap()
                    .unwrap()
            });
            let mut proof = i.proof.clone();
            proof.operation_kind =
                crate::metadata_command::DELETE_CURRENT_OBJECT_BUCKET_WRITE_OPERATION_KIND.into();
            proof.target_context = Some(i.request.key.as_str().into());
            MetadataCommandEnvelope::new(
                id,
                MetadataCommandPayload::DeleteObjectVersion(Box::new(
                    crate::metadata_command::DeleteObjectVersionCommand {
                        bucket_write_reservation: proof,
                        bucket: i.request.bucket.clone(),
                        key: i.request.key.clone(),
                        version_id: version,
                        mode: crate::metadata_command::DeleteObjectVersionMode::Current,
                        target: crate::metadata_command::DeleteObjectVersionTarget::DeleteMarker {
                            write_sequence: sequence,
                        },
                    },
                )),
            )
        };
        install(&i, pending);
        let primary = i.f.remote(NodeId::new(4)).unwrap();
        let _running = serve(primary);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let route = admission
                .complete_fanout_route(id.pg_id(), id.cluster_epoch())
                .unwrap();
            let session = primary
                .client
                .open_complete_fanout_primary(&route, deadline())
                .unwrap();
            let before = i.f.observe();
            let held = reservations(&i);
            let captured = route
                .inspect_request_stream_introduction_contender_remote(
                    scope,
                    &primary.client,
                    &session,
                )
                .unwrap();
            let (_, error) = captured
                .into_remote_drain(&[])
                .err()
                .expect("family or placement must be rejected");
            assert!(
                error.to_string().contains(
                    "requires a covered family with matching placement and independent custody"
                ),
                "{error}"
            );
            assert!(i.f.observe() == before);
            assert_eq!(reservations(&i), held);
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Normal,
    Marker,
    Apply,
}

#[test]
fn staging_stream_introduction_remote_version_reinspects_exact_subject() {
    run(Reply::Normal);
}

#[test]
fn staging_stream_introduction_remote_version_reconfirms_marker() {
    run(Reply::Marker);
}

#[test]
fn staging_stream_introduction_remote_version_resumes_lost_apply() {
    run(Reply::Apply);
}

fn run(reply: Reply) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for remote in [0, 2] {
                for same_key in [true, false] {
                    let i = fixture_with_remotes(target.clone(), [(4, tls), (remote, !tls)]);
                    seed(&i);
                    let id = i.f.context.id();
                    let key = contender_key(
                        &i.request.bucket,
                        &i.request.key,
                        id.pg_id(),
                        if same_key { 0 } else { 2 },
                    );
                    assert_eq!(key == i.request.key, same_key);
                    assert_eq!(
                        topology().object_pg_for(&i.request.bucket, &key),
                        id.pg_id().get()
                    );
                    let next = |member, key: &crate::ObjectKey| {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        pg.next_version_id(&i.request.bucket, key).unwrap()
                    };
                    let original_next = next(4, &key);
                    let waiting_next = next(4, &i.request.key);
                    let reserved_next = crate::VersionId::from_u64(18);
                    assert_ne!(original_next, reserved_next);
                    install(&i, reserve(&i, key.clone()));
                    let primary = i.f.remote(NodeId::new(4)).unwrap();
                    let peer = i.f.remote(NodeId::new(remote)).unwrap();
                    let calls = match reply {
                        Reply::Normal => None,
                        Reply::Marker => Some(fault_reply(
                            primary,
                            RpcKind::MetadataCommandPublicationStart,
                            false,
                        )),
                        Reply::Apply => Some(fault_apply(peer, true)),
                    };
                    let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
                    let baseline = reservations(&i);
                    let shadows = i.f.shadows();
                    let admission = i.f.handle.admit_current_route().unwrap();
                    with_scope(&i, &admission, |scope| {
                        let held = reservations(&i);
                        assert_eq!(held.len(), baseline.len() + 1);
                        let route = admission.complete_fanout_route(id.pg_id(), id.cluster_epoch()).unwrap();
                        let session = primary.client.open_complete_fanout_primary(&route, deadline()).unwrap();
                        let drain = route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).unwrap()
                            .into_remote_drain(&[&*peer.client]).unwrap_or_else(|(_, error)| panic!("{error}"));
                        let result = drain.test_finish_remote(|phase, _| {
                            assert_ne!(phase, "release", "version reservation owns no bucket proof");
                            Ok(())
                        });
                        let ready = if let Some(calls) = &calls {
                            let failure = result.err().expect("injected reply fault must retain the drain");
                            assert_eq!(calls.load(Ordering::SeqCst), 1);
                            assert_eq!(slot_count(&i), 1);
                            assert_eq!(with_pg(&i, |pg| pg.conn.query_row(
                                "SELECT log_index, publication_started FROM metadata_command_pending_slot",
                                [],
                                |row| Ok((row.get::<_, u64>(0)?, row.get::<_, bool>(1)?)),
                            ).unwrap()), (id.log_index().get(), true));
                            assert_eq!(reservations(&i), held);
                            for member in 0..5 {
                                let applied = reply == Reply::Apply && (member <= remote || (remote == 2 && member == 4));
                                assert_eq!(index(&i, member), id.log_index().get() - u64::from(!applied));
                                assert_eq!(next(member, &key), if applied { reserved_next } else { original_next });
                            }
                            let mut retried = Vec::new();
                            let ready = failure.test_retry_remote(|phase, point| {
                                if point == "before" { retried.push(phase); }
                                Ok(())
                            }).unwrap_or_else(|failure| panic!("{}", failure.error()));
                            assert_eq!(calls.load(Ordering::SeqCst), 2);
                            assert_eq!(retried,
                                (reply == Reply::Marker).then_some("marker").into_iter()
                                    .chain(["application"].repeat(if reply == Reply::Apply && remote == 2 { 2 } else { 5 }))
                                    .chain(["retirement"]).collect::<Vec<_>>());
                            ready
                        } else {
                            result.unwrap_or_else(|failure| panic!("{}", failure.error()))
                        };
                        assert_eq!(slot_count(&i), 0);
                        assert_eq!(reservations(&i), held);
                        for member in 0..5 {
                            assert_eq!(index(&i, member), id.log_index().get());
                            assert_eq!(next(member, &key), reserved_next);
                            assert_eq!(next(member, &i.request.key), if same_key { reserved_next } else { waiting_next });
                            let node = i.f.node(NodeId::new(member));
                            let pg = node.get_pg(id.pg_id().get()).unwrap();
                            assert!(pg.get_stream_upload(&i.request.session_id).is_err());
                            let snapshot = pg.command_build_snapshot().unwrap();
                            assert!(sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap().is_none());
                            if let Some(upload) = &i.upload {
                                assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                            }
                            snapshot.finish().unwrap();
                        }
                        let before = i.f.observe();
                        let mut decisions = 0;
                        let decision = ready.prepare_if(None, |snapshot| {
                            decisions += 1;
                            match snapshot {
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::PutObject { current } => assert!(current.is_none()),
                                crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart { upload, part_number } => {
                                    assert_eq!(Some(upload), i.upload.as_ref());
                                    assert!(matches!(i.request.target, crate::StreamUploadTarget::UploadPart { part_number: expected, .. } if expected == part_number));
                                }
                            }
                            Err::<(), _>("decline after remote version reservation")
                        }).unwrap();
                        assert!(matches!(decision, Err("decline after remote version reservation")));
                        assert_eq!(decisions, 1);
                        assert!(i.f.observe() == before);
                        assert_eq!(reservations(&i), held);
                        assert!(route.inspect_request_stream_introduction_contender_remote(scope, &primary.client, &session).err().unwrap().to_string().contains("reinspect winner"));
                        Ok(())
                    }).unwrap().unwrap();
                    assert_eq!(reservations(&i), baseline);
                    assert!(i.f.shadows() == shadows);
                }
            }
        }
    }
}
