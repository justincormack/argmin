// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Real encrypted waiting request, admitted embedded primary and installed
//! Unix/TLS replicas. Remote metadata shadows must never be used as fallback.
use super::*;
use crate::node_runtime::clients::UnixStorageNodeClient;
use crate::storage_rpc::StorageRpcMessageKind as Kind;
use fanout_mixed::{Mixed, Remote};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

macro_rules! with_mixed_ready {
    ($tls:expr, |$f:ident, $mixed:ident, $ready:ident, $admission:ident| $body:block) => {
        with_mixed_ready!($tls, |$f, $mixed, $ready, $admission, crypto, wrap_context| $body)
    };
    ($tls:expr, |$f:ident, $mixed:ident, $ready:ident, $admission:ident, $crypto:ident, $wrap:ident| $body:block) => {{
        let (f, owner, proof) = inputs();
        prepare_bucket(&f, &proof);
        creation::seed_upload(&f);
        let Setup { _dir, map, handle, context } = f;
        let data_pg = topology().object_generation_segment_data_pg(&owner.subject.bucket, &owner.subject.key, GenerationId::MIN, 0).get();
        assert_ne!(data_pg, context.id().pg_id().get(), "fixture needs independent data placement");
        assert_ne!(data_pg, topology().bucket_pg_for(&proof.bucket));
        // Physical payload stays on embedded participants. Only the object's
        // metadata cohort uses the remote witness/trailing replica in this test.
        // Select routes before creating the final admission; no live-map mutation.
        let routes = config(1).pg_routes.into_iter().map(|route| {
            crate::control_plane::PgRouteSnapshot::reconstructed(route.cluster_epoch,
                PgId::new(route.pg_id), route.primary_node_id,
                if route.pg_id == data_pg { vec![NodeId::new(4), NodeId::new(3), NodeId::new(1)] } else { route.acting_set }, route.state)
        });
        let replacement = Arc::new(map.test_clone_with_pg_routes(context.id().cluster_epoch(), routes, []).unwrap());
        drop(handle);
        drop(map);
        let map = replacement;
        let handle = crate::StorageClusterRouteHandle::from_authorized_cluster(crate::StorageCluster::test_from_local_map_with_epoch(Arc::clone(&map), context.id().cluster_epoch()).unwrap());
        let encoded = context.encode_command().unwrap();
        let copy = ContextualCommand::decode_command(encoded.bytes(), encoded.checksum_crc64(), &topology()).unwrap();
        let $mixed = Mixed::from_settled_fixture(map, handle, context, [(0, $tls), (2, !$tls)]);
        let $f = Setup { _dir, map: Arc::clone(&$mixed.map), handle: $mixed.handle.clone(), context: copy };
        let _running: Vec<_> = $mixed.remote.iter().map(Remote::run).collect();
        let $admission = $f.handle.admit_current_route().unwrap();
        let route = $admission.active_put_object_route(&proof.bucket, &owner.subject.key).unwrap();
        let result = route.with_direct_put_scope(Default::default(), |_, scope| {
            let primary = $admission.embedded_publication_route(NodeId::new(4), $f.context.id().pg_id(), $f.context.id().cluster_epoch()).unwrap();
            let section = primary.lock_until(deadline()).unwrap();
            let mut introduction = section.prepare_request_direct_introduction(scope, &owner.subject.id.attempt).unwrap();
            introduction.install().unwrap();
            let mut publication = introduction.into_publication().unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish().unwrap();
            for node in [0, 4, 1, 2, 3] {
                if let Some(peer) = $mixed.remote(NodeId::new(node)) {
                    publication.apply_remote_replica(&peer.client).unwrap();
                } else {
                    publication.apply(NodeId::new(node)).unwrap();
                }
            }
            let mut terminal = publication.into_terminal().unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire().unwrap();
            let window = terminal.into_confirmed_window().unwrap_or_else(|e| panic!("{}", e.error()));
            let plaintext = vec![0x61; 4096];
            let mut $crypto = crate::tests::sse_s3_segment_test_fixture(&plaintext, 0);
            let files = window.prepare_file_dispatch(&$crypto.encryption).unwrap_or_else(|e| panic!("{}", e.error()));
            let writer = files.release_primary(section).unwrap_or_else(|e| panic!("{}", e.error()));
            let prepared = writer.prepare_encryption(4096).unwrap_or_else(|e| panic!("{}", e.error()));
            $crypto.encrypt_for_subject(prepared.encryption_subject(), &plaintext);
            let $wrap = prepared.object_encryption_subject().dek_wrap_subject().aead_context().to_vec();
            let _ = &$wrap;
            let evidence = $crypto.committed_encryption_evidence(prepared.object_encryption_subject());
            $crypto.encryption = evidence.encryption().clone();
            let mut payload = prepared.bind_ciphertext($crypto.storage_bytes.clone(), evidence).unwrap_or_else(|e| panic!("{}", e.error()));
            let owner = files::load_owner(&$f);
            assert_eq!(owner.windows[0].participants.data_pg.get(), data_pg);
            assert!(owner.windows[0].participants.files.iter().all(|node| $mixed.remote(*node).is_none()));
            payload.write_files(&vec![None; owner.windows[0].participants.files.len()]).expect("embedded data participants");
            payload.persist_acknowledgements(None).expect("embedded data primary");
            let $ready = payload.into_acknowledged().unwrap_or_else(|e| panic!("{}", e.error()));
            $body
            Err::<(), _>("stopped with retained cleanup owner")
        }).unwrap();
        assert!(result.is_err());
    }};
}

#[path = "payload_staging_direct_contender_mixed_finish_tests.rs"]
mod finish;

#[path = "payload_staging_direct_request_mixed_finish_tests.rs"]
mod request_finish;

#[test]
fn staging_direct_contender_mixed_unix_tls_keeps_primary_custody_and_exact_retry_order() {
    for tls in [false, true] {
        for part in [false, true] {
            with_mixed_ready!(tls, |f, mixed, ready, admission| {
                let original = files::load_owner(&f);
                let bytes = physical(&f);
                let proofs = reservations(&f, &original.subject.bucket);
                let bounds = ready.test_terminal_bounds();
                let primary = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = primary.lock_until(deadline()).unwrap();
                let id = if part {
                    creation::install_creation(&f).0.subject.id.introduction
                } else {
                    install_next(&f)
                };
                let shadows = mixed.shadows();
                let capture = ready
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut drain = capture
                    .into_embedded_drain(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(drain.id(), id);
                let peer = mixed.remote(NodeId::new(0)).unwrap();
                let trailing = mixed.remote(NodeId::new(2)).unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let corrupt = Arc::new(AtomicBool::new(true));
                let count = Arc::clone(&calls);
                let bad = Arc::clone(&corrupt);
                let lock = f.map.runtime_state().metadata_command_pg_lock(id.pg_id());
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandApplyAndRecord {
                            assert!(
                                lock.try_lock().is_none(),
                                "primary section released during transport"
                            );
                            count.fetch_add(1, Ordering::SeqCst);
                            if bad.load(Ordering::SeqCst) {
                                frame.payload.truncate(1);
                            }
                        }
                    }));
                let before = mixed.observe();
                let attempts = drain.test_attempts();
                assert!(
                    drain.advance_mixed(&section, &peer.client).is_err(),
                    "marker must be first"
                );
                assert_eq!(drain.test_attempts(), attempts);
                assert_eq!(mixed.observe(), before);
                drain.advance_embedded(&section).unwrap();
                let before = mixed.observe();
                assert!(drain.advance_mixed(&section, &trailing.client).is_err());
                let crossed = UnixStorageNodeClient::new(
                    peer.node,
                    id.cluster_epoch(),
                    f._dir.path().join("absent.sock"),
                );
                assert!(drain
                    .advance_mixed(&section, &crossed)
                    .unwrap_err()
                    .to_string()
                    .contains("exact admitted peer client"));
                assert!(
                    drain.advance_embedded(&section).is_err(),
                    "remote witness cannot use its embedded shadow"
                );
                assert_eq!(mixed.observe(), before);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                drain.advance_mixed(&section, &peer.client).unwrap_err();
                assert_eq!(calls.load(Ordering::SeqCst), 1, "no hidden retry");
                assert_eq!(drain.application(peer.node), Applied::Unconfirmed);
                assert_eq!(
                    drain.application(NodeId::new(4)),
                    Applied::NoAttemptObserved
                );
                let after = mixed.observe();
                assert_ne!(after, before, "replica applied before malformed reply");
                assert!(drain.advance_mixed(&section, &trailing.client).is_err());
                assert_eq!(mixed.observe(), after);
                corrupt.store(false, Ordering::SeqCst);
                assert_eq!(
                    drain
                        .advance_mixed(&section, &peer.client)
                        .unwrap()
                        .applied_node(),
                    Some(peer.node)
                );
                assert_eq!(calls.load(Ordering::SeqCst), 2);
                assert_eq!(mixed.observe(), after, "exact retry must not mutate twice");
                assert!(
                    drain.advance_mixed(&section, &trailing.client).is_err(),
                    "primary must apply next"
                );
                for node in [4, 1, 2, 3] {
                    let progress = if node == 2 {
                        drain.advance_mixed(&section, &trailing.client)
                    } else {
                        drain.advance_embedded(&section)
                    }
                    .unwrap();
                    assert_eq!(progress.applied_node(), Some(NodeId::new(node)));
                }
                let attempts = drain.test_attempts();
                assert!(
                    drain.advance_mixed(&section, &peer.client).is_err(),
                    "cannot redispatch after completion"
                );
                assert!(drain.advance_embedded(&section).unwrap().is_ready());
                assert_eq!(drain.test_attempts(), attempts);
                let mut terminal = drain
                    .into_terminal(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                terminal.release_reservation_embedded(&section).unwrap();
                terminal.retire_embedded(&section).unwrap();
                let ready = terminal
                    .into_payload()
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(ready.test_terminal_bounds(), bounds);
                let _inspected = ready
                    .inspect_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                assert_eq!(files::load_owner(&f), original);
                assert_eq!(physical(&f), bytes);
                assert_eq!(reservations(&f, &original.subject.bucket), proofs);
                assert_eq!(mixed.shadows(), shadows);
            });
        }
    }
}

#[test]
fn staging_direct_contender_mixed_expiry_and_budget_reject_before_transport() {
    for tls in [false, true] {
        for expired in [false, true] {
            with_mixed_ready!(tls, |f, mixed, ready, admission| {
                let bounds = ready.test_terminal_bounds();
                let bytes = physical(&f);
                let original = files::load_owner(&f);
                let proofs = reservations(&f, &original.subject.bucket);
                let primary = admission
                    .embedded_publication_route(
                        NodeId::new(4),
                        ready.id().pg_id(),
                        ready.id().cluster_epoch(),
                    )
                    .unwrap();
                let section = primary.lock_until(deadline()).unwrap();
                install_next(&f);
                let capture = ready
                    .inspect_contender_embedded(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                let mut drain = capture
                    .into_embedded_drain(&section)
                    .unwrap_or_else(|e| panic!("{}", e.error()));
                drain.advance_embedded(&section).unwrap();
                let peer = mixed.remote(NodeId::new(0)).unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let observed = Arc::clone(&calls);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, _| {
                        if kind == Kind::MetadataCommandApplyAndRecord {
                            observed.fetch_add(1, Ordering::SeqCst);
                        }
                    }));
                let before = mixed.observe();
                let attempts = drain.test_attempts();
                if !expired {
                    drain.test_limit_attempts(attempts);
                }
                let result = if expired {
                    crate::clock::with_time_override(bounds.1, || {
                        drain.advance_mixed(&section, &peer.client)
                    })
                } else {
                    drain.advance_mixed(&section, &peer.client)
                };
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains(if expired {
                        "original work cutoff"
                    } else {
                        "attempt budget"
                    }),
                    "{error}"
                );
                assert_eq!(drain.test_attempts(), attempts);
                assert_eq!(drain.application(peer.node), Applied::NoAttemptObserved);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
                drop(drain);
                assert_eq!(mixed.observe(), before);
                assert_eq!(physical(&f), bytes);
                assert_eq!(files::load_owner(&f), original);
                assert_eq!(reservations(&f, &original.subject.bucket), proofs);
            });
        }
    }
}
