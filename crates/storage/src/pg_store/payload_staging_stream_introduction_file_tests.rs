// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

//! Fresh request-owned introduction, real encrypted EC files/acks, replicated
//! append and successor window. No raw payload seeding or terminal fabrication.
use super::*;
use crate::node_runtime::traits::ShardStore;
use crate::types::ObjectEncryptionSubject;

fn encrypted_fixture(target: StagingTarget, tls: bool) -> RemoteInputs {
    encrypted_with_endpoints(target, std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)))
}

fn encrypted_with_endpoints<const N: usize>(
    target: StagingTarget,
    endpoints: [(u32, bool); N],
) -> RemoteInputs {
    encrypted_with_upload_checksum(target, endpoints, None)
}

fn encrypted_with_upload_checksum<const N: usize>(
    target: StagingTarget,
    endpoints: [(u32, bool); N],
    upload_checksum: Option<checksum::MultipartChecksumConfig>,
) -> RemoteInputs {
    let clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
    let mut i = fixture_with_remotes(target.clone(), endpoints);
    let crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    i.request.encryption = crypto.encryption.clone();
    // Replace only metadata-only fixture setup, before any request admission.
    // Every member receives one exact provisional MPU encryption lineage.
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
        if let Some(upload) = &i.upload {
            let changed = pg
                .conn
                .execute(
                    "UPDATE multipart_uploads SET encryption_type = ?2, encryption_state = ?3,
                        checksum_algorithm = COALESCE(?4, checksum_algorithm),
                        checksum_type = COALESCE(?5, checksum_type) WHERE upload_id = ?1",
                    rusqlite::params![
                        &upload.upload_id,
                        crypto.encryption.encryption_type() as u8,
                        crypto.encryption.encode_state(),
                        upload_checksum.map(|config| config.algorithm().wire_tag()),
                        upload_checksum.map(|config| config.checksum_type().wire_tag()),
                    ],
                )
                .unwrap();
            assert_eq!(changed, 1);
        }
        pg.refresh_metadata_command_state_digest().unwrap();
        pg.recover_complete_command_state(
            PgStoreRecoveryContext::for_node(NodeId::new(member)),
            &topology(),
        )
        .unwrap();
    }
    if let Some(upload) = &i.upload {
        i.upload = Some(with_pg(&i, |pg| {
            pg.get_multipart_upload(&upload.upload_id).unwrap()
        }));
    }
    for peer in &i.f.remote {
        peer.server.test_install_window_receiver_peers(
            i.f.remote.iter().map(|p| (p.node, p.client.test_execution_endpoint().clone())).collect(),
            crate::node_runtime::pg_store::payload_staging::tests::complete_log_rpc::window_receiver_auth_for(i.f.context.id().cluster_epoch(), peer.node.as_u32()),
        );
    }
    drop(clock);
    i
}

fn owner(i: &RemoteInputs) -> StagingOwnerRecord {
    with_pg(i, |pg| {
        let snapshot = pg.command_build_snapshot().unwrap();
        let owner = sql::load(&pg.conn, i.f.context.id().pg_id(), &i.request.session_id)
            .unwrap()
            .unwrap();
        snapshot.finish().unwrap();
        owner
    })
}

fn ciphertext(
    i: &RemoteInputs,
    owner: &StagingOwnerRecord,
) -> crate::tests::SseS3SegmentTestFixture {
    let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
    assert_eq!(crypto.encryption, i.request.encryption);
    assert_eq!(
        crypto.encryption.key_binding(),
        crate::ObjectEncryptionKeyBinding::ProvisionalV1
    );
    match &owner.subject.target {
        StagingTarget::StreamPut => {
            let subject = crate::SegmentEncryptionSubject::standard_object(
                ObjectEncryptionSubject::standard_object(
                    owner.subject.bucket_incarnation,
                    &i.request.bucket,
                    &i.request.key,
                    owner.subject.payload_generation,
                    &crypto.encryption,
                ),
                0,
                4,
            );
            crypto.encrypt_standard_segment_for_subject(&subject, 0, b"data");
        }
        StagingTarget::UploadPart {
            upload_id,
            upload_generation,
            part_number,
        } => {
            let subject = crate::SegmentEncryptionSubject::multipart_part(
                ObjectEncryptionSubject::standard_object(
                    owner.subject.bucket_incarnation,
                    &i.request.bucket,
                    &i.request.key,
                    *upload_generation,
                    &crypto.encryption,
                ),
                upload_id,
                *part_number,
                owner.subject.payload_generation,
                0,
                4,
            );
            crypto.encrypt_multipart_segment_for_subject(
                &subject,
                upload_id,
                *part_number,
                owner.subject.payload_generation,
                0,
                b"data",
            );
        }
        StagingTarget::DirectPut => unreachable!(),
    }
    crypto
}

fn shards(owner: &StagingOwnerRecord, stored: &[u8]) -> Vec<Vec<u8>> {
    window_shards(&owner.windows[0], stored)
}

fn window_shards(window: &StagingWindow, stored: &[u8]) -> Vec<Vec<u8>> {
    let ec = window.geometry.ec;
    let len = stored.len().div_ceil(usize::from(ec.k));
    let mut shards = vec![vec![0; len]; usize::from(ec.k + ec.m)];
    for (shard, bytes) in shards.iter_mut().zip(stored.chunks(len)) {
        shard[..bytes.len()].copy_from_slice(bytes);
    }
    let (data, parity) = shards.split_at_mut(usize::from(ec.k));
    ec::ErasureCodec::new(ec::EcConfig::new(ec.k, ec.m).unwrap())
        .unwrap()
        .encode(
            &data.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            &mut parity.iter_mut().map(Vec::as_mut_slice).collect::<Vec<_>>(),
        )
        .unwrap();
    shards
}

fn require_payload(
    i: &RemoteInputs,
    owner: &StagingOwnerRecord,
    crypto: &crate::tests::SseS3SegmentTestFixture,
    shards: &[Vec<u8>],
) {
    require_window_payload(i, &owner.windows[0], crypto, shards, b"data");
}

fn require_window_payload(
    i: &RemoteInputs,
    window: &StagingWindow,
    crypto: &crate::tests::SseS3SegmentTestFixture,
    shards: &[Vec<u8>],
    plaintext: &[u8],
) {
    let encryption = with_pg(i, |pg| {
        pg.get_stream_upload(&i.request.session_id)
            .unwrap()
            .encryption
    });
    require_window_payload_with_encryption(i, window, &encryption, crypto, shards, plaintext);
}

fn require_window_payload_with_encryption(
    i: &RemoteInputs,
    window: &StagingWindow,
    encryption: &crate::ObjectEncryption,
    crypto: &crate::tests::SseS3SegmentTestFixture,
    shards: &[Vec<u8>],
    plaintext: &[u8],
) {
    let stored = require_window_files_and_acks(i, window, shards, crypto.storage_bytes.len());
    assert_eq!(stored, crypto.storage_bytes);
    assert_eq!(
        crypto.open_provisional_payload(encryption, &stored),
        plaintext
    );
}

fn require_window_files_and_acks(
    i: &RemoteInputs,
    window: &StagingWindow,
    shards: &[Vec<u8>],
    stored_len: usize,
) -> Vec<u8> {
    let mut stored = Vec::new();
    for (index, expected) in shards.iter().enumerate() {
        let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
        let bytes =
            i.f.node(window.participants.files[index])
                .read_shard_file(window.participants.data_pg.get(), &key)
                .unwrap();
        assert_eq!(&bytes, expected);
        let node = i.f.node(window.participants.acknowledgement_primary);
        let pg = node.get_pg(window.participants.data_pg.get()).unwrap();
        let ack = pg.stat_shard(&key).unwrap();
        assert_eq!(ack.size, expected.len() as u64);
        assert_eq!(ack.crc64, checksum::crc64::checksum(expected));
        if index < usize::from(window.geometry.ec.k) {
            stored.extend_from_slice(&bytes);
        }
    }
    stored.truncate(stored_len);
    stored
}

fn require_no_payload(i: &RemoteInputs, retained: &StagingOwnerRecord) {
    require_no_window_payload(i, &retained.windows[0]);
}

fn require_no_window_payload(i: &RemoteInputs, window: &StagingWindow) {
    let pg_id = window.participants.data_pg.get();
    let ack_node = i.f.node(window.participants.acknowledgement_primary);
    let ack_pg = ack_node.get_pg(pg_id).unwrap();
    for (index, &node) in window.participants.files.iter().enumerate() {
        let key = crate::ShardKey::new(&window.segment_hash, window.start.get(), index as u8);
        assert!(matches!(
            i.f.node(node).read_shard_file(pg_id, &key),
            Err(crate::StoreError::NotFound)
        ));
        assert!(matches!(
            ack_pg.stat_shard(&key),
            Err(crate::StoreError::NotFound)
        ));
    }
}

fn wait_for_primary_release<T>(
    primary: &fanout_mixed::Remote,
    pg: PgId,
    release: impl FnOnce() -> T,
) -> T {
    use std::sync::mpsc::{sync_channel, RecvTimeoutError};
    let (entered_tx, entered) = sync_channel(1);
    let (resume_tx, resume) = sync_channel(1);
    let resume = std::sync::Mutex::new(resume);
    primary.server.test_before_window_release(Arc::new(move || {
        entered_tx.send(()).unwrap();
        resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
    }));
    let outcome = std::thread::scope(|scope| {
        let (done_tx, done) = sync_channel(1);
        let monitor = scope.spawn(move || {
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            primary.server.test_require_window_primary_held(pg);
            assert!(matches!(
                done.recv_timeout(Duration::from_millis(50)),
                Err(RecvTimeoutError::Timeout)
            ));
            resume_tx.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let outcome = release();
        done_tx.send(()).unwrap();
        monitor.join().unwrap();
        outcome
    });
    primary.server.test_require_window_primary_released(pg);
    primary.server.test_before_window_release(Arc::new(|| {}));
    outcome
}

fn require_published_successor(
    i: &RemoteInputs,
    before: &StagingOwnerRecord,
    previous: &crate::StreamUploadSegmentRecord,
    second: &crate::StreamUploadSegmentRecord,
    stored_size: u64,
) {
    let after = owner(i);
    assert_eq!(after.subject, before.subject);
    assert_eq!(after.lifecycle, before.lifecycle);
    assert_eq!(after.resources, before.resources);
    assert_eq!(after.windows.len(), 3);
    assert_eq!(&after.windows[..2], &before.windows);
    let next = &after.windows[2];
    assert_eq!(next.index, 2);
    assert!(next.start.get() >= before.windows[1].end.get());
    assert_eq!(after.reserved_end, next.end);
    assert_eq!(
        after.maximum_cutoff_ms,
        before.maximum_cutoff_ms.max(next.cutoff_ms)
    );
    assert_eq!(
        after.references,
        [
            before.references[0].clone(),
            StagingReference {
                window_index: 1,
                segment_hash: before.windows[1].segment_hash,
                physical_vid: before.windows[1].start,
                logical_size: second.size,
                stored_size,
                destination: StagingDestination::Stream,
            },
        ],
    );
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg_id = before.subject.object_pg;
        let pg = node.get_pg(pg_id.get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            sql::load(&pg.conn, pg_id, &i.request.session_id).unwrap(),
            Some(after.clone()),
            "retained owner differs on node {member}",
        );
        assert_eq!(
            pg.list_stream_segments(&i.request.session_id).unwrap(),
            [previous.clone(), second.clone()],
            "two-segment manifest differs on node {member}",
        );
        let pending: u64 = pg
            .conn
            .query_row(
                "SELECT COUNT(*) FROM metadata_command_pending_slot",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(pending, 0, "pending slot remains on node {member}");
        snapshot.finish().unwrap();
    }
    require_no_window_payload(i, next);
}

fn part_abort_finish_faults(
    i: &RemoteInputs,
    fault: &'static str,
) -> Arc<std::sync::Mutex<Vec<(u32, Kind)>>> {
    use Kind::{
        MetadataCommandApplyAndRecord as Apply, MetadataCommandPendingSlotRemove as Retire,
        MetadataCommandPublicationStart as Publish,
    };

    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    for peer in &i.f.remote {
        let node = peer.node.as_u32();
        let events = Arc::clone(&events);
        peer.server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                if !matches!(
                    kind,
                    Publish
                        | Apply
                        | Retire
                        | Kind::MetadataCommandPgLockAcquire
                        | Kind::MetadataCommandPgLockRelease
                        | Kind::StagingParkedPartAbortInstall
                        | Kind::StagingStreamPartSnapshot
                        | Kind::StagingStreamPartPrepare
                        | Kind::StagingStreamPartInstall
                        | Kind::ProofRelease
                ) && !((matches!(fault.split_whitespace().nth(2), Some("drive" | "request"))
                    || fault == "part EOF snapshot abort")
                    && kind == Kind::StagingStreamIntroductionContender)
                {
                    return;
                }
                let mut events = events.lock().unwrap();
                let previous = events
                    .iter()
                    .filter(|&&event| event == (node, kind))
                    .count();
                let first = !events.contains(&(node, kind));
                events.push((node, kind));
                assert!(
                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                        .unwrap()
                        .is_ok(),
                    "node {node} rejected {kind:?}"
                );
                if fault == "part EOF snapshot abort"
                    && node == 4
                    && kind == Kind::StagingStreamPartSnapshot
                {
                    frame.payload = rpc::encode_storage_rpc_success_response(
                        b"malformed UploadPart EOF snapshot",
                    );
                } else if fault == "part abort request release"
                    && node == 4
                    && kind == Kind::MetadataCommandPgLockRelease
                {
                    frame.payload = rpc::encode_storage_rpc_success_response(
                        b"malformed abort release acknowledgement",
                    );
                } else if fault == "part abort finish"
                    && first
                    && matches!((node, kind), (4, Publish | Retire) | (2, Apply))
                {
                    frame.payload = rpc::encode_storage_rpc_success_response(
                        b"lost UploadPart abort phase confirmation",
                    );
                } else {
                    use rpc::StorageRpcErrorCode as Code;
                    let code = match (fault, node, kind, first) {
                        (
                            "part abort drive" | "part abort request",
                            4,
                            Kind::StagingParkedPartAbortInstall,
                            true,
                        )
                        | ("part abort drive" | "part abort drive exhausted", 4, Retire, true)
                        | (
                            "part abort drive expired",
                            4,
                            Kind::StagingParkedPartAbortInstall,
                            true,
                        ) => Code::MetadataCommandMutationUncertain,
                        (
                            "part abort drive exhausted",
                            4,
                            Kind::StagingParkedPartAbortInstall,
                            _,
                        ) if previous < 2 => Code::MetadataCommandMutationUncertain,
                        (
                            "part abort drive integrity" | "part abort request integrity",
                            4,
                            Kind::StagingParkedPartAbortInstall,
                            true,
                        ) => Code::MetadataCommandIntegrity,
                        ("part abort retry", 4, Publish | Retire, true)
                        | ("part abort retry apply", 2, Apply, true)
                        | ("part abort exhausted", 4, Publish, _)
                        | ("part abort cutoff", 4, Publish, true) => {
                            Code::MetadataCommandMutationUncertain
                        }
                        ("part abort integrity" | "part abort request finish", 2, Apply, true) => {
                            Code::MetadataCommandIntegrity
                        }
                        _ => return,
                    };
                    frame.payload =
                        rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                            code,
                            message: "fault after UploadPart abort effect".into(),
                        })
                        .unwrap();
                }
                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                    .unwrap();
            }));
    }
    events
}

fn require_parked_part_aborted(
    i: &RemoteInputs,
    id: MetadataCommandId,
    staged: &StagingOwnerRecord,
) {
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &staged.subject.target
    else {
        unreachable!();
    };
    let expected = close::expected_closed(staged);
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(id.pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            append::load(&pg, staged),
            expected,
            "owner on node {member}"
        );
        assert!(matches!(
            pg.get_stream_upload(&i.request.session_id),
            Err(crate::MetadataError::StreamSessionNotFound { session_id })
                if session_id == i.request.session_id.as_str()
        ));
        assert!(pg
            .list_stream_segments(&i.request.session_id)
            .unwrap()
            .is_empty());
        assert_eq!(
            &pg.get_multipart_upload(upload_id).unwrap(),
            i.upload.as_ref().unwrap()
        );
        assert!(matches!(
            pg.get_multipart_part(upload_id, *part_number),
            Err(crate::MetadataError::PartNotFound { upload_id: missing_upload, part_number: missing_part })
                if missing_upload == upload_id.as_str() && missing_part == *part_number
        ));
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            id.log_index().get()
        );
        snapshot.finish().unwrap();
        assert!(pg
            .inspect_complete_pending_command(member, &topology())
            .unwrap()
            .is_none());
    }
}

fn require_parked_part_publication(
    i: &RemoteInputs,
    id: MetadataCommandId,
    staged_owner: &StagingOwnerRecord,
    proof: &BucketWriteReservationProof,
    staged: &[crate::StreamUploadSegmentRecord],
    last_modified: u64,
) {
    let StagingTarget::UploadPart {
        upload_id,
        part_number,
        ..
    } = &staged_owner.subject.target
    else {
        unreachable!()
    };
    let expected_owner = staged_owner
        .published_part(&StagingBucketResource::capture(
            proof,
            PgId::new(topology().bucket_pg_for(&proof.bucket)),
        ))
        .unwrap();
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(id.pg_id().get()).unwrap();
        let snapshot = pg.command_build_snapshot().unwrap();
        assert_eq!(
            sql::load(&pg.conn, id.pg_id(), &i.request.session_id).unwrap(),
            Some(expected_owner.clone()),
            "part custody on node {member}",
        );
        assert!(matches!(
            pg.get_stream_upload(&i.request.session_id),
            Err(crate::MetadataError::StreamSessionNotFound { session_id })
                if session_id == i.request.session_id.as_str()
        ));
        assert!(pg
            .list_stream_segments(&i.request.session_id)
            .unwrap()
            .is_empty());
        let part = pg.get_multipart_part(upload_id, *part_number).unwrap();
        assert_eq!(
            &pg.get_multipart_upload(upload_id).unwrap(),
            i.upload.as_ref().unwrap()
        );
        assert_eq!(
            part.size,
            staged.iter().map(|segment| segment.size).sum::<u64>()
        );
        assert_eq!(
            part.payload_crc64,
            staged.iter().fold(0, |crc, segment| {
                checksum::crc64::combine(crc, segment.payload_crc64, segment.size)
            })
        );
        assert_eq!(part.part_vid, staged_owner.subject.payload_generation);
        assert_eq!(part.last_modified, last_modified);
        assert_eq!(
            part.placement_cluster_epoch,
            staged.first().map_or(id.cluster_epoch(), |segment| segment
                .placement_cluster_epoch)
        );
        assert_eq!(
            part.checksum.unwrap().as_slice(),
            part.payload_crc64.to_be_bytes()
        );
        let segments = pg
            .get_multipart_part_segments_for_upload_part(
                &i.request.bucket,
                &i.request.key,
                upload_id,
                *part_number,
            )
            .unwrap();
        assert_eq!(segments.len(), staged.len());
        for (part_segment, segment) in segments.iter().zip(staged) {
            assert_eq!(part_segment.segment_index, segment.segment_index);
            assert_eq!(part_segment.segment_vid, segment.segment_vid);
            assert_eq!(part_segment.segment_okh, segment.segment_okh);
            assert_eq!(part_segment.size, segment.size);
            assert_eq!(part_segment.segment_crc64, segment.segment_crc64);
            assert_eq!(part_segment.shard_integrity, segment.shard_integrity);
            assert_eq!(part_segment.data_pg_id, segment.data_pg_id);
            assert_eq!(
                part_segment.placement_cluster_epoch,
                segment.placement_cluster_epoch
            );
            assert_eq!(
                (part_segment.ec_k, part_segment.ec_m),
                (segment.ec_k, segment.ec_m)
            );
        }
        assert_eq!(
            pg.conn
                .query_row(
                    "SELECT COUNT(*) FROM metadata_command_pending_slot",
                    [],
                    |row| row.get::<_, u64>(0),
                )
                .unwrap(),
            0,
            "pending slot on node {member}"
        );
        let state = pg.metadata_command_replica_state().unwrap();
        assert_eq!(state.cluster_epoch, id.cluster_epoch());
        assert_eq!(state.applied_log_index, id.log_index().get());
        snapshot.finish().unwrap();
    }
}

#[derive(Clone, Default)]
struct SuccessorStagingCalls {
    releases: Arc<AtomicUsize>,
    files: Arc<AtomicUsize>,
    acknowledgements: Arc<AtomicUsize>,
}

fn observe_successor_staging(i: &RemoteInputs, reject_release: bool) -> SuccessorStagingCalls {
    let observed = SuccessorStagingCalls::default();
    for peer in &i.f.remote {
        let calls = observed.clone();
        peer.server
            .set_response_frame_test_hook(Arc::new(move |kind, frame| match kind {
                Kind::MetadataCommandPgLockRelease => {
                    calls.releases.fetch_add(1, Ordering::SeqCst);
                    if reject_release {
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .is_ok());
                        frame.payload = rpc::encode_storage_rpc_success_response(
                            b"malformed successor release",
                        );
                    }
                }
                Kind::StagingShardWrite => {
                    calls.files.fetch_add(1, Ordering::SeqCst);
                }
                Kind::StagingShardAckRecord
                    if calls.acknowledgements.fetch_add(1, Ordering::SeqCst) == 0 =>
                {
                    crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                }
                _ => {}
            }));
    }
    observed
}

fn reject_embedded_file_participant(target: StagingTarget, tls: bool, missing: NodeId) {
    let endpoints: [(u32, bool); 4] = (0..5)
        .filter(|&node| NodeId::new(node) != missing)
        .map(|node| (node, tls))
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    published!(
        @fixture encrypted_with_endpoints(target, endpoints),
        |i, primary, route, session, publication, before, held, proof| {
            apply_all(&i, &mut publication);
            let mut terminal = publication.into_terminal().unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.release_creation_proof().unwrap();
            terminal.retire().unwrap();
            let window = terminal.into_confirmed_window().unwrap_or_else(|e| panic!("{}", e.error()));
            let retained = owner(&i);
            let participants = &retained.windows[0].participants;
            let missing_index = participants.files.iter().position(|&node| node == missing).unwrap();
            assert!(missing_index > 0, "a remote file must precede the embedded participant");
            assert!(i.f.remote(participants.acknowledgement_primary).is_some());
            assert!(route.remote_append_primary_client().err().unwrap().to_string()
                .contains("remote object PG cohort"));
            let crypto = ciphertext(&i, &retained);
            let dispatch = window
                .prepare_and_allocate_first_segment(4, |_| Ok::<_, std::convert::Infallible>((crypto.storage_bytes, crypto.payload_crc64)))
                .unwrap_or_else(|e| panic!("{}", e.into_parts().0.error()))
                .into_file_dispatch()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let calls = Arc::new(AtomicUsize::new(0));
            for peer in &i.f.remote {
                let calls = Arc::clone(&calls);
                peer.server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                    if matches!(kind, Kind::StagingShardWrite | Kind::StagingShardAckRecord) {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }
                }));
            }
            let state = i.f.observe();
            let failure = dispatch.stage().err().expect("embedded file participant must fail closed");
            assert!(failure.error().to_string().contains("admitted remote data participant"));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            require_no_payload(&i, &retained);
            drop(failure);
            assert_eq!(i.f.observe(), state);
            assert_retained(&i, &proof);
        }
    );
}

fn settle_parked_version_reservation(
    i: &RemoteInputs,
    id: MetadataCommandId,
    position: u64,
    same_object: bool,
) -> u64 {
    let topology = topology();
    let key = if same_object {
        i.request.key.clone()
    } else {
        let unrelated = (0..1000)
            .map(|n| crate::ObjectKey::new(format!("while-parked-{n}")).unwrap())
            .find(|key| topology.object_pg_for(&i.request.bucket, key) == id.pg_id().get())
            .unwrap();
        assert_ne!(unrelated, i.request.key);
        unrelated
    };
    assert_eq!(
        topology.object_pg_for(&i.request.bucket, &key),
        id.pg_id().get()
    );
    let index = MetadataCommandLogIndex::new(position).unwrap();
    let command = MetadataCommandEnvelope::new(
        MetadataCommandId::new(id.cluster_epoch(), id.pg_id(), index),
        MetadataCommandPayload::ReserveObjectVersion(
            crate::metadata_command::ReserveObjectVersionCommand::new(
                i.request.bucket.clone(),
                key,
                crate::VersionId::from_u64(17),
            ),
        ),
    );
    let context = ContextualCommand::decode_field(command, &[1, 0, 0], &topology).unwrap();
    let encoded = context.encode_command().unwrap();
    for member in 0..5 {
        let node = i.f.node(NodeId::new(member));
        let pg = node.get_pg(id.pg_id().get()).unwrap();
        pg.apply_complete_metadata_command_and_record(member, &encoded, &topology)
            .unwrap();
    }
    index.get()
}

#[test]
fn staging_stream_introduction_buffered_put_promotes_or_cancels_unix_tls() {
    buffered_put_handoff(false);
}

#[test]
fn staging_stream_introduction_buffered_put_abort_only_retries_unix_tls() {
    buffered_put_handoff(true);
}

#[test]
fn staging_stream_introduction_buffered_upload_part_first_append_to_eof_unix_tls() {
    for tls in [false, true] {
        for case in [
            "complete",
            "canceled",
            "crossed PUT",
            "lost cancellation release",
        ] {
            let target = if case == "crossed PUT" {
                StagingTarget::StreamPut
            } else {
                multipart_target()
            };
            let config = checksum::MultipartChecksumConfig::new(
                checksum::ChecksumAlgorithm::Crc64nvme,
                None,
            )
            .unwrap();
            let i = encrypted_with_upload_checksum(
                target,
                std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                Some(config),
            );
            seed(&i);
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let base_id = i.f.context.id();
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let replicas: Vec<_> =
                i.f.remote
                    .iter()
                    .filter(|p| p.node != primary.node)
                    .map(|p| p.client.as_ref())
                    .collect();
            let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
            let parked = with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(base_id.pg_id(), base_id.cluster_epoch())
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let iteration = route
                    .prepare_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &replicas,
                        None,
                        |_| Ok::<_, ()>(()),
                    )
                    .ok()
                    .unwrap()
                    .unwrap();
                let (window, ()) = iteration
                    .finish()
                    .unwrap_or_else(|error| panic!("{}", error.error()));
                let introduction_id = window.id();
                let initial = owner(&i);
                let before = i.f.observe();
                let events = Arc::new(std::sync::Mutex::new(Vec::new()));
                for peer in &i.f.remote {
                    let events = Arc::clone(&events);
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if matches!(
                                kind,
                                Kind::MetadataCommandPgLockRelease
                                    | Kind::StagingShardWrite
                                    | Kind::StagingShardAckRecord
                                    | Kind::ObjectStreamSegmentAppendPrepare
                            ) {
                                events.lock().unwrap().push(kind);
                            }
                            if kind == Kind::MetadataCommandPgLockRelease
                                && case == "lost cancellation release"
                            {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .is_ok());
                                frame.payload = rpc::encode_storage_rpc_success_response(
                                    b"unconfirmed first append cancellation release",
                                );
                            }
                        }));
                }
                let mut notified = false;
                let mut prepared = false;
                let result = window.start_buffered_upload_part(
                    4,
                    |session_id| {
                        assert!(!notified);
                        notified = true;
                        assert_eq!(session_id, &i.request.session_id);
                        assert!(events.lock().unwrap().is_empty());
                        case == "complete"
                    },
                    |context| {
                        assert!(!prepared);
                        prepared = true;
                        let StagingTarget::UploadPart {
                            upload_id,
                            part_number,
                            ..
                        } = &initial.subject.target
                        else {
                            unreachable!()
                        };
                        assert_eq!(context.segment_index(), 0);
                        crypto.encrypt_multipart_segment_for_subject(
                            context.subject(),
                            upload_id,
                            *part_number,
                            initial.subject.payload_generation,
                            0,
                            b"data",
                        );
                        Ok::<_, ()>((crypto.storage_bytes.clone(), crypto.payload_crc64))
                    },
                );
                let trace = events.lock().unwrap();
                match case {
                    "complete" => {
                        assert!(notified && prepared);
                        let parked = result.ok().unwrap().into_parked().ok().unwrap();
                        assert_eq!(
                            parked.next_buffered_segment(),
                            Some((&i.request.session_id, 1))
                        );
                        let first_file = trace
                            .iter()
                            .position(|&kind| kind == Kind::StagingShardWrite)
                            .unwrap();
                        assert!(trace[..first_file].contains(&Kind::MetadataCommandPgLockRelease));
                        assert_eq!(trace.last(), Some(&Kind::MetadataCommandPgLockRelease));
                        primary
                            .server
                            .test_require_window_primary_released(base_id.pg_id());
                        Ok(Some(parked))
                    }
                    "canceled" => {
                        assert!(notified && !prepared);
                        let canceled = result.ok().unwrap().into_parked().err().unwrap();
                        assert_eq!(canceled.session_id(), &i.request.session_id);
                        assert_eq!(*trace, [Kind::MetadataCommandPgLockRelease]);
                        primary
                            .server
                            .test_require_window_primary_released(base_id.pg_id());
                        assert_eq!(i.f.observe(), before);
                        require_no_payload(&i, &initial);
                        Ok(None)
                    }
                    "crossed PUT" => {
                        assert!(!notified && !prepared);
                        assert!(trace.is_empty());
                        drop(trace);
                        let failure = result.err().unwrap().into_before_append().ok().unwrap();
                        assert!(failure
                            .error()
                            .to_string()
                            .contains("requires an UploadPart introduction"));
                        let cleanup = (*failure)
                            .into_cleanup()
                            .ok()
                            .expect("crossed target must retain cleanup custody");
                        assert_eq!(cleanup.introduction_id(), introduction_id);
                        assert_eq!(
                            cleanup.subject(),
                            (&i.request.bucket, &i.request.key, &i.request.session_id)
                        );
                        assert_eq!(
                            *events.lock().unwrap(),
                            [Kind::MetadataCommandPgLockRelease]
                        );
                        primary
                            .server
                            .test_require_window_primary_released(base_id.pg_id());
                        assert_eq!(i.f.observe(), before);
                        require_no_payload(&i, &initial);
                        Ok(None)
                    }
                    "lost cancellation release" => {
                        assert!(notified && !prepared);
                        assert_eq!(*trace, [Kind::MetadataCommandPgLockRelease]);
                        drop(trace);
                        let failure = result.err().unwrap().into_before_append().ok().unwrap();
                        let recovery = (*failure)
                            .into_cleanup()
                            .err()
                            .expect("unconfirmed release cannot permit cleanup");
                        assert_eq!(recovery.introduction_id(), introduction_id);
                        assert_eq!(
                            recovery.subject(),
                            (&i.request.bucket, &i.request.key, &i.request.session_id)
                        );
                        assert!(matches!(
                            recovery.error(),
                            crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                crate::StoreError::StorageRpc {
                                    operation: "release complete primary section",
                                    ..
                                }
                            )
                        ));
                        assert_eq!(
                            *events.lock().unwrap(),
                            [Kind::MetadataCommandPgLockRelease]
                        );
                        assert_eq!(i.f.observe(), before);
                        require_no_payload(&i, &initial);
                        Ok(None)
                    }
                    _ => unreachable!(),
                }
            })
            .unwrap()
            .unwrap();
            drop(admission);
            let Some(parked) = parked else { continue };
            let terminal_index = parked.observation().prefix.applied_log_index + 1;
            let staged_owner = owner(&i);
            let staged = with_pg(&i, |pg| {
                pg.list_stream_segments(&i.request.session_id).unwrap()
            });
            assert_eq!(staged.len(), 1);
            let upload = i.upload.as_ref().unwrap();
            let StagingTarget::UploadPart { part_number, .. } = &staged_owner.subject.target else {
                unreachable!()
            };
            let input = crate::StreamPartFinalizeInput {
                upload_id: &upload.upload_id,
                part_number: *part_number,
                session_id: &i.request.session_id,
                total_size: 4,
                payload_crc64: crypto.payload_crc64,
            };
            let bucket_pg_id = PgId::new(topology().bucket_pg_for(&i.request.bucket));
            let bucket_node =
                i.f.node(i.f.map.pg_route(bucket_pg_id).unwrap().primary_node_id());
            let proofs = || {
                bucket_node
                    .get_pg(bucket_pg_id.get())
                    .unwrap()
                    .durable_bucket_write_reservations(&i.request.bucket)
                    .unwrap()
            };
            let before = proofs();
            let mut proof = None;
            let fresh = i.f.handle.admit_current_route().unwrap();
            let confirmed = parked
                .finish_upload_part_eof(&fresh, &input, |snapshot| {
                    assert_eq!(snapshot.staged_size, 4);
                    assert_eq!(snapshot.staged_payload_crc64, crypto.payload_crc64);
                    proof = Some(BucketWriteReservationProof::from(
                        proofs()
                            .iter()
                            .find(|record| !before.contains(record))
                            .unwrap(),
                    ));
                    Ok::<_, ()>(crate::PreparedStreamPartCommit {
                        value: "first buffered part",
                        last_modified: u64::MAX,
                        checksum: Some(
                            crate::ChecksumBytes::new(crypto.payload_crc64.to_be_bytes()).unwrap(),
                        ),
                    })
                })
                .unwrap();
            assert_eq!(confirmed.outcome.value, "first buffered part");
            assert!(confirmed.section_release_error.is_none());
            assert_eq!(proofs(), before);
            require_parked_part_publication(
                &i,
                MetadataCommandId::new(
                    base_id.cluster_epoch(),
                    base_id.pg_id(),
                    crate::metadata_command::MetadataCommandLogIndex::new(terminal_index).unwrap(),
                ),
                &staged_owner,
                &proof.unwrap(),
                &staged,
                confirmed.outcome.last_modified,
            );
            require_window_payload_with_encryption(
                &i,
                &staged_owner.windows[0],
                &upload.encryption,
                &crypto,
                &window_shards(&staged_owner.windows[0], &crypto.storage_bytes),
                b"data",
            );
        }
    }
}

#[test]
fn staging_retained_upload_part_cohort_same_pg_finishes_across_workers() {
    let dir = test_util::tempdir();
    let bucket = crate::BucketName::try_from("retained-upload-part-fixture-bucket").unwrap();
    let key = crate::ObjectKey::new("worker-owned-part").unwrap();
    let session = crate::tests::stream_session_id("cohort-body");
    let part = 1;
    let first = b"first";
    let second = b"second";
    let size = (first.len() + second.len()) as u64;
    let crc = checksum::crc64::checksum(b"firstsecond");
    let mut first_crypto = crate::tests::sse_s3_segment_test_fixture(first, 0);
    let mut second_crypto = crate::tests::sse_s3_segment_test_fixture(second, 1);
    assert_eq!(first_crypto.encryption, second_crypto.encryption);
    let (mut cohort, upload_id) =
        crate::test_support::TestRetainedUploadPartCohort::start_with_upload(
            dir.path(),
            &bucket,
            &key,
            crate::OwnerIdentity::from_principal("fixture-owner"),
            first_crypto.encryption.clone(),
        )
        .unwrap();
    let handle = cohort.route_handle();
    let body = std::thread::scope(|workers| {
        workers
            .spawn(|| {
                let admission = handle.admit_current_route().unwrap();
                let route = admission
                    .active_multipart_object_route(&bucket, &key)
                    .unwrap();
                let upload = route
                    .load_multipart_upload_for_part(&upload_id)
                    .unwrap()
                    .into_authorized_part(part);
                cohort
                    .assert_buffered_part_started(
                        &admission,
                        upload,
                        &session,
                        std::num::NonZeroU64::new(first.len() as u64).unwrap(),
                        |context| {
                            assert_eq!(context.segment_index(), 0);
                            Ok::<_, ()>(first_crypto.encrypt_part_from_ingress(context, first))
                        },
                    )
                    .expect("start retained fixture body")
            })
            .join()
            .unwrap()
    });
    let body = std::thread::scope(|workers| {
        workers
            .spawn(|| {
                let admission = handle.admit_current_route().unwrap();
                assert_eq!(body.next_segment(), (&session, 1));
                body.assert_append(
                    &admission,
                    &cohort,
                    std::num::NonZeroU64::new(second.len() as u64).unwrap(),
                    |context| {
                        assert_eq!(context.segment_index(), 1);
                        Ok::<_, ()>(second_crypto.encrypt_part_from_ingress(context, second))
                    },
                )
                .unwrap()
            })
            .join()
            .unwrap()
    });
    assert_eq!(body.next_segment(), (&session, 2));

    let finished = std::thread::scope(|workers| {
        workers
            .spawn(|| {
                let admission = handle.admit_current_route().unwrap();
                body.assert_finish(&admission, &cohort, size, crc, |snapshot| {
                    assert_eq!(
                        (snapshot.staged_size, snapshot.staged_payload_crc64),
                        (size, crc)
                    );
                    Ok::<_, ()>(crate::PreparedStreamPartCommit {
                        value: (),
                        last_modified: u64::MAX,
                        checksum: None,
                    })
                })
                .unwrap()
            })
            .join()
            .unwrap()
    });
    cohort.test_pin_streamed_part_physical_evidence(part);
    cohort
        .finish_with_streamed_part(part, &[first.len() as u64, second.len() as u64], crc)
        .unwrap();

    for member in 0..3 {
        let pg = PgStore::open(
            &dir.path()
                .join(format!("retained-part/node-{member}/pg-0000")),
            0,
        )
        .unwrap();
        let published = pg.get_multipart_part(&upload_id, part).unwrap();
        assert_eq!(published.size, size);
        assert_eq!(published.payload_crc64, crc);
        assert_eq!(published.last_modified, finished.last_modified);
        assert!(pg
            .durable_bucket_write_reservations(&bucket)
            .unwrap()
            .is_empty());
        assert!(pg.list_stream_segments(&session).unwrap().is_empty());
        assert!(pg
            .pending_metadata_command_slot_any_epoch(member)
            .unwrap()
            .is_none());
        assert_eq!(
            pg.metadata_command_replica_state()
                .unwrap()
                .applied_log_index,
            4
        );
    }
}

#[test]
fn staging_stream_introduction_authorized_upload_part_ingress_unix_tls() {
    use crate::node_runtime::pg_store::payload_staging::RemoteIntroductionRequestFailure as RequestFailure;
    use crate::node_runtime::pg_store::RemoteIntroductionRunError as RunError;
    for tls in [false, true] {
        for case in [
            "matching",
            "buffered",
            "buffered retry",
            "later stopped",
            "later rejected",
            "later allocation",
            "later binding",
            "later finished",
            "eof acquire lost",
            "canceled empty",
            "canceled buffered",
            "crossed key",
            "stale record",
            "unconfirmed install",
            "unconfirmed absent slot",
            "unsent install",
        ] {
            let absent_slot = case == "unconfirmed absent slot";
            let uncertain = case == "unconfirmed install" || absent_slot;
            let unsent = case == "unsent install";
            let lose_ack = case == "buffered retry";
            let later_preprogress = matches!(
                case,
                "later rejected" | "later allocation" | "later binding"
            );
            let buffered_success = matches!(
                case,
                "buffered"
                    | "buffered retry"
                    | "later stopped"
                    | "later finished"
                    | "eof acquire lost"
            ) || later_preprogress;
            let buffered = matches!(
                case,
                "buffered" | "canceled buffered" | "unconfirmed install"
            ) || buffered_success
                || absent_slot
                || unsent;
            let canceled = matches!(case, "canceled empty" | "canceled buffered");
            let accepted = !matches!(case, "crossed key" | "stale record") && !uncertain && !unsent;
            let i = encrypted_with_upload_checksum(
                multipart_target(),
                std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                Some(
                    checksum::MultipartChecksumConfig::new(
                        checksum::ChecksumAlgorithm::Crc64nvme,
                        None,
                    )
                    .unwrap(),
                ),
            );
            seed(&i);
            if absent_slot {
                with_pg(&i, |pg| {
                    pg.conn.execute_batch(
                    "CREATE TEMP TRIGGER reject_intro_install BEFORE INSERT ON metadata_command_pending_slot
                     BEGIN SELECT RAISE(ABORT, 'reject introduction before slot insertion'); END;"
                ).unwrap()
                });
            }
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let id = i.f.context.id();
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
            let capture = Arc::clone(&calls);
            let attempted = Arc::new(std::sync::Mutex::new(None));
            let capture_command = Arc::clone(&attempted);
            let ack_replies = Arc::new(AtomicUsize::new(0));
            for peer in i.f.remote.iter().filter(|peer| peer.node != primary.node) {
                let ack_replies = Arc::clone(&ack_replies);
                peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if lose_ack && kind == Kind::StagingShardAckRecord {
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                        if ack_replies.fetch_add(1, Ordering::SeqCst) == 0 {
                            crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                        }
                    }
                }));
            }
            let primary_ack_replies = Arc::clone(&ack_replies);
            primary
                .server
                .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if lose_ack && kind == Kind::StagingShardAckRecord {
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                        if primary_ack_replies.fetch_add(1, Ordering::SeqCst) == 0 {
                            crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                        }
                    }
                    if matches!(
                        kind,
                        Kind::MetadataCommandPgLockAcquire
                            | Kind::StagingStreamIntroductionDecision
                            | Kind::StagingStreamIntroductionInstall
                    ) {
                        capture.lock().unwrap().push(kind);
                    }
                    if uncertain && kind == Kind::StagingStreamIntroductionDecision {
                        let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload)
                            .unwrap()
                            .unwrap();
                        let command =
                            rpc::complete_stream_introduction_decision::test_prepared_command(
                                &bytes,
                            );
                        let context = ContextualCommand::decode_command(
                            command.command,
                            command.checksum,
                            &topology(),
                        )
                        .unwrap();
                        let previous = capture_command
                            .lock()
                            .unwrap()
                            .replace((context.id(), checksum::sha256::digest(command.command)));
                        assert!(previous.is_none());
                    }
                    if uncertain && kind == Kind::StagingStreamIntroductionInstall {
                        assert_eq!(
                            rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_err(),
                            absent_slot
                        );
                        frame.payload =
                            rpc::encode_storage_rpc_success_response(b"unconfirmed installation");
                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true)
                            .unwrap();
                    }
                }));
            let object_route = admission
                .active_multipart_object_route(&i.request.bucket, &i.request.key)
                .unwrap();
            let crate::StreamUploadTarget::UploadPart {
                upload_id,
                part_number,
            } = &i.request.target
            else {
                unreachable!();
            };
            let authorized = if !matches!(case, "crossed key" | "stale record") {
                // This fixture redirects only the complete-command clients.
                // Mint the candidate from the remote owner's record, not the
                // legacy lookup client still pointing at the local shadow.
                crate::MultipartUploadPartCandidate::from_record(with_pg(&i, |pg| {
                    pg.get_multipart_upload(upload_id).unwrap()
                }))
                .into_authorized_part(*part_number)
            } else {
                let mut stale = i.upload.clone().unwrap();
                if case == "crossed key" {
                    stale.key = crate::ObjectKey::new("crossed-key").unwrap();
                } else {
                    // Keep upload ID, target, encryption and generation the same.
                    stale.initiated_at += 1;
                }
                crate::AuthorizedMultipartUploadPart::assume_authorized(stale, *part_number)
            };
            let bucket_pg = PgId::new(topology().bucket_pg_for(&i.request.bucket));
            let bucket_node =
                i.f.node(i.f.map.pg_route(bucket_pg).unwrap().primary_node_id());
            let proofs = || {
                bucket_node
                    .get_pg(bucket_pg.get())
                    .unwrap()
                    .durable_bucket_write_reservations(&i.request.bucket)
                    .unwrap()
            };
            let before_proofs = proofs();
            let before = i.f.observe();
            let mut entered = false;
            let mut decided = false;
            let notified = std::cell::Cell::new(false);
            let mut prepared = false;
            let mut buffered_payload = buffered.then(|| b"data".to_vec());
            let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
            let result = object_route.with_remote_upload_part_ingress(
                authorized, &i.request.session_id, |ingress| {
                    entered = true;
                    let scoped_proofs = proofs();
                    assert_eq!(scoped_proofs.len(), before_proofs.len() + 1);
                    let creation_proof = BucketWriteReservationProof::from(scoped_proofs.iter()
                            .find(|record| !before_proofs.contains(record)).unwrap());
                    if unsent {
                        ingress.test_expire_install_before_dispatch();
                    }
                    let iteration = ingress.run_first_body_bounded(
                        buffered.then(|| std::num::NonZeroU64::new(4).unwrap()),
                        |snapshot| {
                            decided = true;
                            let crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot::UploadPart {
                                upload, part_number: observed,
                            } = snapshot else { panic!("expected UploadPart decision"); };
                            assert_eq!(upload, i.upload.as_ref().unwrap());
                            assert_eq!(observed, *part_number);
                            Ok::<_, ()>(case)
                        },
                        &mut |session| {
                            assert!(accepted, "only confirmed introduction can notify ingress");
                            assert!(!notified.replace(true));
                            assert_eq!(session, &i.request.session_id);
                            assert!(with_pg(&i, |pg| pg.get_stream_upload(session)).is_ok());
                            !canceled
                        },
                        &mut |context| {
                            assert!(accepted && notified.get() && buffered && !canceled);
                            assert!(!prepared);
                            prepared = true;
                            let plaintext = buffered_payload.take().expect("first segment still buffered");
                            let retained = owner(&i);
                            assert_eq!(context.segment_index(), 0);
                            crypto.encrypt_multipart_segment_for_subject(
                                context.subject(), upload_id, *part_number,
                                retained.subject.payload_generation, 0, &plaintext,
                            );
                            Ok::<_, ()>((crypto.storage_bytes.clone(), crypto.payload_crc64))
                        },
                    );
                    if case == "stale record" {
                        let failure = iteration.err().unwrap().into_request_failure().ok().unwrap();
                        return Some(Err(failure));
                    }
                    if uncertain || unsent {
                        let Err(run_error) = iteration else {
                            panic!("unconfirmed install must not transfer a confirmed window");
                        };
                        let RunError::Finish(stopped) = &run_error else { panic!("must stop at installation"); };
                        assert!(stopped.error().to_string().contains("installation"));
                        assert!(stopped.retry_stop().is_some());
                        let slot = with_pg(&i, |pg| pg.inspect_complete_pending_command(4, &topology()).unwrap());
                        if absent_slot || unsent {
                            assert!(slot.is_none());
                        } else {
                            let slot = slot.unwrap();
                            assert_eq!(slot.id, stopped.id());
                            assert!(!slot.publication_started);
                        }
                        assert!(proofs().iter().any(|record| BucketWriteReservationProof::from(record) == creation_proof));
                        let failure = run_error.into_request_failure().ok().expect("stopped installation must detach");
                        assert!(matches!(
                            ingress.run(|_| -> Result<(), ()> { panic!("must not repeat the decision") }),
                            Err(RunError::Preparation(_))
                        ));
                        return Some(Err(failure));
                    }
                    let (started, ()) = match iteration {
                        Ok(Ok((started, decision))) => {
                            assert_eq!(decision, case);
                            (started, ())
                        }
                        Ok(Err(())) => panic!("authorized introduction was declined"),
                        Err(RunError::Preparation(failure)) => match failure.into_retry() {
                            Ok(_) => panic!("unexpected contender retry"),
                            Err(crate::node_runtime::pg_store::StreamIntroductionError::Store(
                                crate::StoreError::StorageRpc { detail, .. },
                            )) => panic!("authorized introduction RPC: {}", detail.as_str()),
                            Err(error) => panic!("authorized introduction: {error}"),
                        },
                        Err(RunError::Finish(stopped)) => panic!("{}", stopped.error()),
                    };
                    let started = started.ok().expect("confirmed introduction must hand off its body");
                    primary.server.test_require_window_primary_released(id.pg_id());
                    Some(Ok(started))
                },
            ).map(|exit| exit.into_finished().ok().expect("creation-proof release must be confirmed"));
            let trace = calls.lock().unwrap();
            match case {
                "crossed key" => assert!(trace.is_empty()),
                "stale record" | "unsent install" => assert_eq!(
                    *trace,
                    [
                        Kind::MetadataCommandPgLockAcquire,
                        Kind::StagingStreamIntroductionDecision,
                    ]
                ),
                _ if buffered_success => {
                    // File handoff and append take successor sections. They may
                    // open more locks but must not restart introduction.
                    let (first, successor) = trace.split_at(3);
                    assert_eq!(
                        first,
                        [
                            Kind::MetadataCommandPgLockAcquire,
                            Kind::StagingStreamIntroductionDecision,
                            Kind::StagingStreamIntroductionInstall,
                        ]
                    );
                    assert!(!successor.is_empty());
                    assert!(successor
                        .iter()
                        .all(|kind| *kind == Kind::MetadataCommandPgLockAcquire));
                }
                _ => assert_eq!(
                    *trace,
                    [
                        Kind::MetadataCommandPgLockAcquire,
                        Kind::StagingStreamIntroductionDecision,
                        Kind::StagingStreamIntroductionInstall,
                    ]
                ),
            }
            assert_eq!(entered, case != "crossed key");
            assert_eq!(decided, !matches!(case, "crossed key" | "stale record"));
            assert_eq!(notified.get(), accepted);
            assert_eq!(prepared, buffered_success);
            assert_eq!(
                ack_replies.load(Ordering::SeqCst),
                2 * usize::from(lose_ack)
            );
            assert_eq!(buffered_payload.is_some(), buffered && !prepared);
            if uncertain {
                assert_eq!(proofs().len(), before_proofs.len() + 1);
                assert!(before_proofs.iter().all(|proof| proofs().contains(proof)));
            } else {
                assert_eq!(proofs(), before_proofs);
            }
            drop(trace);
            drop(admission);
            match case {
                _ if buffered_success || canceled || case == "matching" => {
                    let started = result.unwrap().unwrap().unwrap().ok().unwrap();
                    let retained = owner(&i);
                    assert_eq!(
                        retained.subject.target,
                        StagingTarget::UploadPart {
                            upload_id: upload_id.clone(),
                            upload_generation: i.upload.as_ref().unwrap().object_generation_id,
                            part_number: *part_number,
                        }
                    );
                    if buffered_success {
                        require_window_payload_with_encryption(
                            &i,
                            &retained.windows[0],
                            &i.upload.as_ref().unwrap().encryption,
                            &crypto,
                            &window_shards(&retained.windows[0], &crypto.storage_bytes),
                            b"data",
                        );
                    } else {
                        require_no_payload(&i, &retained);
                    }
                    if canceled {
                        let cleanup = started.into_canceled().ok().unwrap();
                        assert_eq!(
                            cleanup.subject(),
                            (&i.request.bucket, &i.request.key, &i.request.session_id)
                        );
                        assert_eq!(cleanup.introduction_id(), retained.subject.id.introduction);
                        let fresh = i.f.handle.admit_current_route().unwrap();
                        let confirmed = cleanup.abort(&fresh).ok().expect("exact UploadPart abort");
                        assert_eq!(
                            confirmed.id.log_index().get(),
                            retained.subject.id.introduction.log_index().get() + 1
                        );
                        assert!(confirmed.section_release_error.is_none());
                        primary
                            .server
                            .test_require_window_primary_released(id.pg_id());
                        require_parked_part_aborted(&i, confirmed.id, &retained);
                        assert_eq!(proofs(), before_proofs);
                        continue;
                    }
                    if later_preprogress {
                        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                        let allocation = Arc::new(std::sync::Mutex::new(None));
                        for peer in &i.f.remote {
                            let calls = Arc::clone(&calls);
                            let allocation = Arc::clone(&allocation);
                            peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                if matches!(kind, Kind::ObjectStreamSegmentAppendPrepare | Kind::MetadataCommandPgLockRelease | Kind::StagingShardWrite | Kind::StagingShardAckRecord | Kind::StagingStreamAppendInstall) {
                                    calls.lock().unwrap().push(kind);
                                }
                                if kind == Kind::ObjectStreamSegmentAppendPrepare {
                                    let body = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                                    if body.starts_with(b"SALR") {
                                        let digest = body[6..38].try_into().unwrap();
                                        let segment = rpc::complete_stream_allocation::decode_response(&body, digest).unwrap();
                                        assert!(allocation.lock().unwrap().replace((segment, digest)).is_none());
                                        if case == "later allocation" {
                                            crate::node_runtime::server::StorageNodeServer::test_lose_stream_allocation_reply();
                                        }
                                    } else {
                                        assert!(body.starts_with(b"SFOK"));
                                    }
                                }
                                if case == "later binding" && kind == Kind::MetadataCommandPgLockRelease {
                                    assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), b"");
                                    frame.payload = rpc::encode_storage_rpc_success_response(b"lost successor binding release");
                                }
                            }));
                        }
                        let fresh = i.f.handle.admit_current_route().unwrap();
                        let mut later = crate::tests::sse_s3_segment_test_fixture(b"next", 1);
                        let mut prepared = 0;
                        let parked = started.into_buffered().ok().unwrap();
                        let anchor_index = parked.observation().prefix.applied_log_index;
                        let anchor = MetadataCommandId::new(
                            id.cluster_epoch(),
                            id.pg_id(),
                            crate::metadata_command::MetadataCommandLogIndex::new(anchor_index)
                                .unwrap(),
                        );
                        let failed = parked
                            .append_buffered_bounded(&fresh, 4, |context| {
                                prepared += 1;
                                assert_eq!(context.segment_index(), 1);
                                if case == "later rejected" {
                                    return Err("later encryption declined");
                                }
                                later.encrypt_multipart_segment_for_subject(
                                    context.subject(),
                                    upload_id,
                                    *part_number,
                                    retained.subject.payload_generation,
                                    1,
                                    b"next",
                                );
                                Ok((later.storage_bytes.clone(), later.payload_crc64))
                            })
                            .err()
                            .expect("later failure must not park");
                        let (allocation_failure, binding_failure) = if case == "later binding" {
                            (None, Some(failed.into_file_handoff_failure().ok().unwrap()))
                        } else {
                            (Some(failed.into_allocation_failure().ok().unwrap()), None)
                        };
                        drop(fresh);
                        assert_eq!(prepared, 1);
                        let subject = (&i.request.bucket, &i.request.key, &i.request.session_id);
                        if let Some(failure) = allocation_failure {
                            assert_eq!(failure.anchor_id(), anchor);
                            assert_eq!(failure.subject(), subject);
                            assert_eq!(failure.next_segment_index(), Some(1));
                            if case == "later rejected" {
                                assert!(!failure.entered_allocator());
                                assert_eq!(
                                    format!("{:?}", failure.error()),
                                    "Prepare(\"later encryption declined\")"
                                );
                                assert!(allocation.lock().unwrap().is_none());
                                assert!(calls.lock().unwrap().is_empty());
                            } else {
                                assert!(failure.entered_allocator());
                                let (_, digest) = allocation.lock().unwrap().take().unwrap();
                                assert!(failure.matches_attempt(digest, &later.storage_bytes));
                                let mut crossed = digest;
                                crossed[0] ^= 1;
                                assert!(!failure.matches_attempt(crossed, &later.storage_bytes));
                                let mut crossed_bytes = later.storage_bytes.clone();
                                crossed_bytes[0] ^= 1;
                                assert!(!failure.matches_attempt(digest, &crossed_bytes));
                                assert_eq!(
                                    *calls.lock().unwrap(),
                                    [Kind::ObjectStreamSegmentAppendPrepare]
                                );
                            }
                        } else {
                            let failure = binding_failure.unwrap();
                            assert_eq!(failure.anchor_id(), anchor);
                            assert_eq!(failure.subject(), subject);
                            let (segment, _) = allocation.lock().unwrap().take().unwrap();
                            assert!(failure.matches_allocation(&segment, &later.storage_bytes));
                            let mut crossed = segment.clone();
                            crossed.segment_index += 1;
                            assert!(!failure.matches_allocation(&crossed, &later.storage_bytes));
                            assert!(
                                matches!(failure.error(),
                                crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                    crate::StoreError::StorageRpc {
                                        operation: "release complete primary section",
                                        detail,
                                        ..
                                    }
                                ) if detail.as_str() == "nonempty release acknowledgement"),
                                "{:?}",
                                failure.error()
                            );
                            assert_eq!(
                                *calls.lock().unwrap(),
                                [
                                    Kind::ObjectStreamSegmentAppendPrepare,
                                    Kind::ObjectStreamSegmentAppendPrepare,
                                    Kind::MetadataCommandPgLockRelease,
                                ]
                            );
                        }
                        with_pg(&i, |pg| {
                            assert!(pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .is_none());
                            assert_eq!(
                                pg.list_stream_segments(&i.request.session_id)
                                    .unwrap()
                                    .len(),
                                1
                            );
                        });
                        assert_eq!(owner(&i), retained);
                        require_no_window_payload(&i, &retained.windows[1]);
                        assert_eq!(proofs(), before_proofs);
                        continue;
                    }
                    if case == "later stopped" {
                        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                        let capture = Arc::clone(&calls);
                        primary.server.set_response_frame_test_hook(Arc::new(
                            move |kind, frame| {
                                if matches!(
                                    kind,
                                    Kind::StagingStreamAppendInstall
                                        | Kind::MetadataCommandPublicationStart
                                ) {
                                    capture.lock().unwrap().push(kind);
                                }
                                if kind == Kind::StagingStreamAppendInstall {
                                    assert!(rpc::decode_storage_rpc_response_payload(
                                        &frame.payload
                                    )
                                    .unwrap()
                                    .is_ok());
                                    frame.payload = rpc::encode_storage_rpc_error_response(
                                        &rpc::StorageRpcErrorResponse {
                                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                            message:
                                                "later append installation outcome not confirmed"
                                                    .into(),
                                        },
                                    )
                                    .unwrap();
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            },
                        ));
                        let fresh = i.f.handle.admit_current_route().unwrap();
                        let mut later = crate::tests::sse_s3_segment_test_fixture(b"next", 1);
                        let mut prepared = 0;
                        let stopped = started
                            .into_buffered()
                            .ok()
                            .unwrap()
                            .append_buffered_bounded(&fresh, 4, |context| {
                                prepared += 1;
                                assert_eq!(context.segment_index(), 1);
                                later.encrypt_multipart_segment_for_subject(
                                    context.subject(),
                                    upload_id,
                                    *part_number,
                                    retained.subject.payload_generation,
                                    1,
                                    b"next",
                                );
                                Ok::<_, ()>((later.storage_bytes.clone(), later.payload_crc64))
                            })
                            .err()
                            .expect("capacity errors must stop the bounded append")
                            .into_stop()
                            .ok()
                            .expect("not a reopen or park failure")
                            .into_recovery()
                            .ok()
                            .expect("known append identity must detach");
                        drop(fresh);
                        assert_eq!(prepared, 1);
                        assert_eq!(*calls.lock().unwrap(), [Kind::StagingStreamAppendInstall]);
                        assert_eq!(
                            stopped.subject(),
                            (&i.request.bucket, &i.request.key, &i.request.session_id)
                        );
                        assert_eq!(format!("{:?}", stopped.stop()), "NonTransient");
                        assert_eq!(
                            format!("{:?}", stopped.test_installation_observation().unwrap()),
                            "Unconfirmed"
                        );
                        with_pg(&i, |pg| {
                            let slot = pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .unwrap();
                            assert!(!slot.publication_started);
                            let bytes: Vec<u8> = pg
                                .conn
                                .query_row(
                                    "SELECT command_bytes FROM metadata_command_pending_slot",
                                    [],
                                    |row| row.get(0),
                                )
                                .unwrap();
                            assert!(
                                stopped.matches_command(slot.id, checksum::sha256::digest(&bytes))
                            );
                            assert_eq!(
                                pg.list_stream_segments(&i.request.session_id)
                                    .unwrap()
                                    .len(),
                                1
                            );
                        });
                        assert_eq!(owner(&i), retained);
                        assert_eq!(proofs(), before_proofs);
                        continue;
                    }
                    let fresh = i.f.handle.admit_current_route().unwrap();
                    let (eof, size, crc, retained, segment_count) = if buffered {
                        let parked = started.into_buffered().ok().unwrap();
                        assert_eq!(
                            parked.next_buffered_segment(),
                            Some((&i.request.session_id, 1))
                        );
                        if case == "later finished" {
                            let crossed = crate::StorageClusterRouteHandle::from_authorized_cluster(
                                i.f.handle.current(),
                            );
                            let crossed_admission = crossed.admit_current_route().unwrap();
                            let mut second = crate::tests::sse_s3_segment_test_fixture(b"next", 1);
                            let prepares = std::cell::Cell::new(0);
                            let reopen = parked
                                .append_buffered_bounded(&crossed_admission, 4, |context| {
                                    prepares.set(prepares.get() + 1);
                                    assert_eq!(context.segment_index(), 1);
                                    second.encrypt_multipart_segment_for_subject(
                                        context.subject(),
                                        upload_id,
                                        *part_number,
                                        retained.subject.payload_generation,
                                        1,
                                        b"next",
                                    );
                                    Ok::<_, ()>((
                                        second.storage_bytes.clone(),
                                        second.payload_crc64,
                                    ))
                                })
                                .err()
                                .unwrap()
                                .into_reopen()
                                .ok()
                                .unwrap();
                            assert_eq!(prepares.get(), 0);
                            assert!(reopen
                                .error()
                                .to_string()
                                .contains("original route admission domain and generation"));
                            let parked = reopen
                                .retry(&fresh)
                                .ok()
                                .expect("same typed owner resumes the unconsumed buffer");
                            assert_eq!(prepares.get(), 1);
                            assert_eq!(
                                parked.next_buffered_segment(),
                                Some((&i.request.session_id, 2))
                            );
                            let crc = checksum::crc64::combine(
                                crypto.payload_crc64,
                                second.payload_crc64,
                                4,
                            );
                            (parked.into_eof(8, crc), 8, crc, owner(&i), 2)
                        } else {
                            (
                                parked.into_eof(4, crypto.payload_crc64),
                                4,
                                crypto.payload_crc64,
                                retained,
                                1,
                            )
                        }
                    } else {
                        (
                            started.into_empty_eof().ok().unwrap().into_eof(),
                            0,
                            checksum::crc64::checksum(&[]),
                            retained,
                            0,
                        )
                    };
                    let staged = with_pg(&i, |pg| {
                        pg.list_stream_segments(&i.request.session_id).unwrap()
                    });
                    assert_eq!(staged.len(), segment_count);
                    let terminal_index = with_pg(&i, |pg| {
                        pg.metadata_command_replica_state()
                            .unwrap()
                            .applied_log_index
                            + 1
                    });
                    let mut finalization_proof = None;
                    let decide = |snapshot: crate::StreamPartFinalizeSnapshot| {
                        assert_eq!(
                            (snapshot.staged_size, snapshot.staged_payload_crc64),
                            (size, crc)
                        );
                        assert!(finalization_proof.is_none());
                        finalization_proof = Some(BucketWriteReservationProof::from(
                            proofs()
                                .iter()
                                .find(|record| !before_proofs.contains(record))
                                .unwrap(),
                        ));
                        Ok::<_, ()>(crate::PreparedStreamPartCommit {
                            value: case,
                            last_modified: u64::MAX,
                            checksum: Some(crate::ChecksumBytes::new(crc.to_be_bytes()).unwrap()),
                        })
                    };
                    if case == "eof acquire lost" {
                        let bucket_primary = i.f.map.pg_route(bucket_pg).unwrap().primary_node_id();
                        let peer = i.f.remote(bucket_primary).unwrap();
                        let committed = Arc::new(std::sync::Mutex::new(None));
                        let captured = Arc::clone(&committed);
                        peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind != Kind::BucketWriteReservationAcquire {
                                return;
                            }
                            let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap().unwrap();
                            let response = rpc::decode_bucket_write_reservation_record_response(&bytes).unwrap();
                            let rpc::StorageRpcBucketWriteReservationAcquireOutcome::Acquired(proof) = response.outcome else {
                                panic!("fault must lose the reply to a committed acquisition");
                            };
                            assert!(captured.lock().unwrap().replace(proof).is_none(), "must not mint a second proof");
                            crate::node_runtime::server::StorageNodeServer::test_lose_bucket_reservation_acquire_reply();
                        }));
                        let failure = eof
                            .finish::<(), ()>(&fresh, |_| {
                                panic!("unconfirmed acquisition reached decision")
                            })
                            .err()
                            .expect("lost acquisition reply");
                        let failure = failure
                            .into_early_retry()
                            .expect_err("cannot retry an ambiguous acquisition");
                        let recovery = failure
                            .into_unconfirmed_acquisition()
                            .expect("retain exact EOF for recovery");
                        drop(fresh);
                        assert_eq!(recovery.body(), (size, crc));
                        assert_eq!(
                            recovery.subject(),
                            (&i.request.bucket, &i.request.key, &i.request.session_id)
                        );
                        assert!(
                            matches!(recovery.error(), crate::BucketSnapshotLoadError::Store(crate::StoreError::StorageRpc {
                            failure, ..
                        }) if failure.wire_code() == rpc::StorageRpcWireErrorCode::TransportClosed)
                        );
                        let acquired = committed.lock().unwrap().take().unwrap();
                        assert!(recovery.matches_acquisition(bucket_pg, &acquired));
                        assert!(!recovery
                            .matches_acquisition(PgId::new(bucket_pg.get() + 1), &acquired));
                        let mut crossed = acquired.clone();
                        crossed.reservation_id.push('x');
                        assert!(!recovery.matches_acquisition(bucket_pg, &crossed));
                        let mut crossed = acquired.clone();
                        crossed.owner_token.push('x');
                        assert!(!recovery.matches_acquisition(bucket_pg, &crossed));
                        let mut crossed = acquired.clone();
                        crossed.target_context = Some("crossed object".into());
                        assert!(!recovery.matches_acquisition(bucket_pg, &crossed));
                        let after = proofs();
                        assert_eq!(after.len(), before_proofs.len() + 1);
                        assert!(after.contains(&acquired));
                        assert!(before_proofs.iter().all(|proof| after.contains(proof)));
                        assert_eq!(owner(&i), retained);
                        with_pg(&i, |pg| {
                            assert!(pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .is_none());
                            assert_eq!(
                                pg.list_stream_segments(&i.request.session_id).unwrap(),
                                staged
                            );
                        });

                        // The request owner can disappear. The bucket PG's own
                        // expiry path must still reap the orphaned proof, without
                        // treating it as authority to abort or commit the part.
                        drop(recovery);
                        // Backdate only this test fixture's lease; shifting the
                        // frontend clock would also skew its RPC signatures.
                        let mut expired = acquired.clone();
                        expired.lease_deadline = expired.created_at;
                        let changed = bucket_node
                            .get_pg(bucket_pg.get())
                            .unwrap()
                            .conn
                            .execute(
                                "UPDATE bucket_write_reservations SET lease_deadline = ?1
                             WHERE bucket_name = ?2 AND reservation_id = ?3 AND owner_token = ?4",
                                rusqlite::params![
                                    expired.lease_deadline,
                                    &expired.bucket,
                                    &expired.reservation_id,
                                    &expired.owner_token
                                ],
                            )
                            .unwrap();
                        assert_eq!(changed, 1);
                        assert!(proofs().contains(&expired));
                        // The fixture also starts with expired reservations.
                        // The drain legitimately reaps those in the same pass.
                        let now = crate::clock::current_time_millis();
                        assert!(before_proofs
                            .iter()
                            .all(|proof| proof.lease_deadline <= now));
                        let release_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                        let observed = Arc::clone(&release_count);
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                assert_ne!(kind, Kind::BucketWriteReservationAcquire);
                                if kind == Kind::BucketWriteReservationRelease {
                                    assert!(rpc::decode_storage_rpc_response_payload(
                                        &frame.payload
                                    )
                                    .unwrap()
                                    .unwrap()
                                    .is_empty());
                                    observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                }
                            }));
                        let delete =
                            i.f.handle
                                .current()
                                .test_begin_bucket_delete_if_current(&i.request.bucket);
                        if let Err(crate::BucketWriteDrainError::Store(
                            crate::StoreError::StorageRpc { detail, .. },
                        )) = &delete
                        {
                            panic!("bucket drain RPC failed: {}", detail.as_str());
                        }
                        assert!(
                            matches!(
                                delete,
                                Err(crate::BucketWriteDrainError::Metadata(
                                    crate::MetadataError::BucketNotEmpty
                                ))
                            ),
                            "DeleteBucket must still see the MPU: {delete:?}"
                        );
                        assert_eq!(
                            release_count.load(std::sync::atomic::Ordering::Relaxed),
                            before_proofs.len() + 1,
                        );
                        assert!(proofs().is_empty());
                        assert_eq!(owner(&i), retained);
                        with_pg(&i, |pg| {
                            assert_eq!(
                                pg.get_multipart_upload(upload_id).unwrap(),
                                *i.upload.as_ref().unwrap()
                            );
                            assert_eq!(
                                pg.list_stream_segments(&i.request.session_id).unwrap(),
                                staged
                            );
                            assert!(pg
                                .inspect_complete_pending_command(4, &topology())
                                .unwrap()
                                .is_none());
                            assert_eq!(
                                pg.metadata_command_replica_state()
                                    .unwrap()
                                    .applied_log_index
                                    + 1,
                                terminal_index
                            );
                        });
                        continue;
                    }
                    let confirmed = if case == "later finished" {
                        let foreign = crate::StorageClusterRouteHandle::from_authorized_cluster(i.f.handle.current());
                        let foreign = foreign.admit_current_route().unwrap();
                        let early = eof.finish::<(), ()>(&foreign, |_| panic!("crossed EOF ran the decision"))
                            .err().expect("crossed admission must reject EOF")
                            .into_early_retry().expect("crossed admission must retain EOF custody");
                        assert!(format!("{:?}", early.error()).contains("original route admission domain and generation"));
                        assert_eq!(proofs(), before_proofs);
                        let now = crate::clock::current_time_millis();
                        bucket_node.get_pg(bucket_pg.get()).unwrap().begin_durable_bucket_write_drain_with_effect_fence(
                            &i.request.bucket, "eof-test-drain", "eof-test-owner", id.cluster_epoch(), now, now + 60_000,
                            crate::types::AdmittedRouteEffectFence::unbounded(id.cluster_epoch()),
                        ).unwrap();
                        let early = early.retry::<(), ()>(&fresh, |_| panic!("failed reservation ran the decision"))
                            .err().expect("bucket reservation must be rejected")
                            .into_early_retry().expect("failed reservation must retain EOF custody");
                        assert!(matches!(early.test_reservation_error(),
                            Some(crate::BucketSnapshotLoadError::Metadata(crate::MetadataError::BucketWriteDraining))
                        ), "{early:?}");
                        assert_eq!(bucket_node.get_pg(bucket_pg.get()).unwrap().conn.execute(
                            "DELETE FROM bucket_write_drains WHERE bucket_name = ?1 AND drain_id = 'eof-test-drain'",
                            [&i.request.bucket.as_str()],
                        ).unwrap(), 1);
                        assert_eq!(proofs(), before_proofs);
                        assert_eq!(owner(&i), retained);
                        with_pg(&i, |pg| {
                            assert!(pg.inspect_complete_pending_command(4, &topology()).unwrap().is_none());
                            assert_eq!(pg.list_stream_segments(&i.request.session_id).unwrap(), staged);
                        });
                        early.retry(&fresh, decide)
                    } else {
                        eof.finish(&fresh, decide)
                    }.unwrap_or_else(|error| panic!("{case}: EOF: {error:?}"));
                    assert_eq!(confirmed.outcome.value, case);
                    assert!(confirmed.section_release_error.is_none());
                    assert_eq!(proofs(), before_proofs);
                    require_parked_part_publication(
                        &i,
                        MetadataCommandId::new(
                            id.cluster_epoch(),
                            id.pg_id(),
                            crate::metadata_command::MetadataCommandLogIndex::new(terminal_index)
                                .unwrap(),
                        ),
                        &retained,
                        &finalization_proof.unwrap(),
                        &staged,
                        confirmed.outcome.last_modified,
                    );
                }
                "crossed key" => {
                    let error = result.err().unwrap();
                    assert!(matches!(
                        error,
                        crate::BucketSnapshotLoadError::Store(
                            crate::StoreError::RouteCapabilitySubjectMismatch {
                                operation: "authorized UploadPart introduction route",
                            }
                        )
                    ));
                    assert_eq!(i.f.observe(), before);
                }
                "stale record" => {
                    let failure = result.unwrap().unwrap().unwrap().err().unwrap();
                    assert!(matches!(
                        failure,
                        RequestFailure::Preparation(
                            crate::node_runtime::pg_store::StreamIntroductionError::Store(
                                crate::StoreError::RouteCapabilitySubjectMismatch {
                                    operation:
                                        "stream introduction exact authorized UploadPart record"
                                }
                            )
                        )
                    ));
                    assert_eq!(i.f.observe(), before);
                }
                "unsent install" => {
                    let failure = result.unwrap().unwrap().unwrap().err().unwrap();
                    let RequestFailure::UnacceptedInstall { error, stop } = failure else {
                        panic!("unsent install must not require command recovery");
                    };
                    assert!(
                        error.to_string().contains("installation")
                            && error.to_string().contains("deadline")
                    );
                    assert!(stop.to_string().contains("not an exact transient"));
                    assert_eq!(i.f.observe(), before);
                }
                "unconfirmed install" | "unconfirmed absent slot" => {
                    let failure = result.unwrap().unwrap().unwrap().err().unwrap();
                    let RequestFailure::Introduction(recovery) = failure else {
                        panic!("unconfirmed install must retain command recovery");
                    };
                    let (candidate, digest) = attempted.lock().unwrap().unwrap();
                    assert_eq!(candidate.pg_id(), id.pg_id());
                    assert_eq!(candidate.cluster_epoch(), id.cluster_epoch());
                    assert!(recovery.matches_command(candidate, digest));
                    let mut crossed_digest = digest;
                    crossed_digest[0] ^= 1;
                    assert!(!recovery.matches_command(candidate, crossed_digest));
                    let crossed_id = MetadataCommandId::new(
                        candidate.cluster_epoch(),
                        candidate.pg_id(),
                        crate::metadata_command::MetadataCommandLogIndex::new(
                            candidate.log_index().get() + 1,
                        )
                        .unwrap(),
                    );
                    assert!(!recovery.matches_command(crossed_id, digest));
                    assert!(recovery.error().to_string().contains("installation"));
                    assert!(recovery
                        .retry_stop()
                        .to_string()
                        .contains("not an exact transient"));
                    let durable = proofs();
                    let exact = durable
                        .iter()
                        .find(|record| !before_proofs.contains(record))
                        .unwrap();
                    assert!(recovery.matches_reservation(exact));
                    for other in &before_proofs {
                        assert!(!recovery.matches_reservation(other));
                    }
                    with_pg(&i, |pg| {
                        assert!(matches!(
                            pg.get_stream_upload(&i.request.session_id),
                            Err(crate::MetadataError::StreamSessionNotFound { .. })
                        ));
                    });
                }
                _ => unreachable!(),
            }
        }
    }
}

#[test]
fn staging_stream_introduction_first_body_custody_unix_tls() {
    use crate::node_runtime::pg_store::command_log::RemoteUploadPartFirstBodyHandoff as Handoff;
    for tls in [false, true] {
        for (case, lost_reply) in [
            ("preparation", false),
            ("preparation", true),
            ("geometry", false),
            ("geometry", true),
            ("empty eof release", true),
            ("canceled empty release", true),
            ("canceled buffered release", true),
            ("allocation", false),
            ("binding inspection", false),
            ("binding release", false),
            ("progress", false),
            ("progress capacity", false),
            ("progress exhausted", false),
            ("progress cutoff", false),
            ("progress park", false),
            ("park", false),
        ] {
            let i = encrypted_fixture(multipart_target(), tls);
            seed(&i);
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let id = i.f.context.id();
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let crate::StreamUploadTarget::UploadPart { part_number, .. } = i.request.target else {
                unreachable!();
            };
            let authorized =
                crate::MultipartUploadPartCandidate::from_record(i.upload.clone().unwrap())
                    .into_authorized_part(part_number);
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            let notified = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let allocation_reply = Arc::new(std::sync::Mutex::new(None));
            let lost_allocation_digest = Arc::new(std::sync::Mutex::new(None));
            let binding = matches!(case, "binding inspection" | "binding release");
            let empty = matches!(case, "empty eof release" | "canceled empty release");
            let canceled = matches!(case, "canceled empty release" | "canceled buffered release");
            let intro_release = empty || canceled;
            let progress = case.starts_with("progress");
            for peer in &i.f.remote {
                let events = Arc::clone(&events);
                let notified = Arc::clone(&notified);
                let allocation_reply = Arc::clone(&allocation_reply);
                let lost_allocation_digest = Arc::clone(&lost_allocation_digest);
                peer.server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if progress || case == "park" {
                            if !notified.load(Ordering::SeqCst) {
                                return;
                            }
                            let mut events = events.lock().unwrap();
                            let first = !events.contains(&kind);
                            let retired = events.contains(&Kind::MetadataCommandPendingSlotRemove);
                            events.push(kind);
                            if case == "progress cutoff" && first && kind == Kind::ObjectStreamSegmentAppendPrepare {
                                let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                                let digest = bytes[6..38].try_into().unwrap();
                                let segment = rpc::complete_stream_allocation::decode_response(&bytes, digest).unwrap();
                                assert!(allocation_reply.lock().unwrap().replace(segment).is_none());
                            }
                            if progress && first && kind == Kind::StagingShardAckRecord {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                            }
                            if progress && case != "progress park" && (first || case == "progress exhausted") && kind == Kind::MetadataCommandPendingSlotRemove {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                    code: if case == "progress capacity" {
                                        rpc::StorageRpcErrorCode::ResourceExhausted
                                    } else {
                                        rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain
                                    },
                                    message: "first UploadPart append retirement reply fault".into(),
                                }).unwrap();
                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                            }
                            if matches!(case, "park" | "progress park") && retired && kind == Kind::MetadataCommandPgLockRelease {
                                assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), b"");
                                frame.payload = rpc::encode_storage_rpc_success_response(b"unconfirmed first append park");
                            }
                            return;
                        }
                        if matches!(
                            kind,
                            Kind::MetadataCommandPgLockRelease
                                | Kind::ObjectStreamSegmentAppendPrepare
                                | Kind::StagingShardWrite
                                | Kind::StagingShardAckRecord
                                | Kind::StagingStreamAppendInstall
                        ) {
                            events.lock().unwrap().push(kind);
                        }
                        if lost_reply && kind == Kind::MetadataCommandPgLockRelease {
                            assert_eq!(
                                rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .unwrap(),
                                b""
                            );
                            frame.payload = rpc::encode_storage_rpc_success_response(
                                b"unconfirmed preparation cleanup release",
                            );
                        }
                        if case == "allocation" && kind == Kind::ObjectStreamSegmentAppendPrepare {
                            let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                            let digest = bytes[6..38].try_into().unwrap();
                            let allocated = rpc::complete_stream_allocation::decode_response(&bytes, digest).unwrap();
                            assert_eq!(allocated.segment_index, 0);
                            assert!(lost_allocation_digest.lock().unwrap().replace(digest).is_none());
                            crate::node_runtime::server::StorageNodeServer::test_lose_stream_allocation_reply();
                        }
                        if binding && kind == Kind::ObjectStreamSegmentAppendPrepare {
                            let bytes = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                            if bytes.starts_with(b"SALR") {
                                let digest = bytes[6..38].try_into().unwrap();
                                let segment = rpc::complete_stream_allocation::decode_response(&bytes, digest).unwrap();
                                assert!(allocation_reply.lock().unwrap().replace(segment).is_none());
                            } else {
                                assert!(bytes.starts_with(b"SFOK"));
                                if case == "binding inspection" {
                                    frame.payload = rpc::encode_storage_rpc_success_response(b"unconfirmed inspection");
                                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                }
                            }
                        }
                        if case == "binding release" && kind == Kind::MetadataCommandPgLockRelease {
                            assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), b"");
                            frame.payload = rpc::encode_storage_rpc_success_response(b"unconfirmed binding release");
                        }
                    }));
            }
            let mut initial = None;
            let mut prepares = 0;
            let mut stopped_park = None;
            let mut stopped_binding = None;
            let mut stopped_allocation = None;
            let mut stopped_intro_release = None;
            let mut stopped_append = None;
            let exit = admission
                .active_multipart_object_route(&i.request.bucket, &i.request.key)
                .unwrap()
                .with_authorized_upload_part_introduction_scope(
                    authorized,
                    &i.request.session_id,
                    |scope| {
                        let route = scope.authorized_upload_part_fanout_route().unwrap();
                        let mut ingress = route.open_authorized_upload_part_ingress(scope).unwrap();
                        let iteration = ingress.run_first_body(
                            (!empty).then(|| std::num::NonZeroU64::new(4).unwrap()),
                            |_| Ok::<_, ()>(()),
                            &mut |session| {
                                assert_eq!(session, &i.request.session_id);
                                assert!(initial.replace(i.f.observe()).is_none());
                                assert!(!notified.swap(true, Ordering::SeqCst));
                                !canceled
                            },
                            &mut |context| {
                                assert_eq!(context.segment_index(), 0);
                                prepares += 1;
                                match case {
                                    "preparation" => Err("first-part encryption declined"),
                                    "geometry" => Ok((vec![0], 0)),
                                    _ if binding
                                        || progress
                                        || matches!(case, "allocation" | "park") =>
                                    {
                                        let crypto = ciphertext(&i, &owner(&i));
                                        assert!(context
                                            .matches_encryption_and_length(&crypto.encryption, 4));
                                        Ok((crypto.storage_bytes, crypto.payload_crc64))
                                    }
                                    _ => unreachable!(),
                                }
                            },
                        );
                        let (result, ()) = iteration.ok().unwrap().unwrap();
                        let failure = result
                            .err()
                            .expect("fault must interrupt first-body handoff");
                        let handoff = if matches!(case, "preparation" | "geometry") {
                            assert!(
                                events.lock().unwrap().is_empty(),
                                "rejection precedes the allocator"
                            );
                            wait_for_primary_release(primary, id.pg_id(), || {
                                failure.into_request_handoff()
                            })
                        } else {
                            failure.into_request_handoff()
                        };
                        match (case, handoff) {
                            ("preparation" | "geometry", Handoff::BeforeAllocation(closed)) => {
                                return Ok(Some(*closed));
                            }
                            (
                                "empty eof release"
                                | "canceled empty release"
                                | "canceled buffered release",
                                Handoff::UnconfirmedIntroductionRelease(recovery),
                            ) => {
                                stopped_intro_release = Some(recovery);
                            }
                            (
                                "binding inspection" | "binding release",
                                Handoff::FileHandoff(recovery),
                            ) => {
                                stopped_binding = Some(recovery);
                            }
                            ("park", Handoff::UnconfirmedAppendRelease(recovery)) => {
                                stopped_park = Some(recovery);
                                primary
                                    .server
                                    .test_require_window_primary_released(id.pg_id());
                            }
                            ("allocation", Handoff::Allocation(recovery)) => {
                                assert_eq!(
                                    *events.lock().unwrap(),
                                    [Kind::ObjectStreamSegmentAppendPrepare]
                                );
                                stopped_allocation = Some(recovery);
                            }
                            (_, handoff @ Handoff::Append(_)) if progress => {
                                let before = owner(&i);
                                assert!(before.references.is_empty());
                                let mut delays = Vec::new();
                                let clock = (case == "progress cutoff").then(|| {
                                    crate::clock::test_time_override_guard(
                                        crate::clock::current_time_millis(),
                                    )
                                });
                                let result = handoff.test_finish_for_request_with_wait(|delay| {
                                    delays.push(delay.as_millis());
                                    if let Some(clock) = &clock {
                                        clock.set(u64::MAX);
                                    }
                                });
                                drop(clock);
                                if case == "progress" {
                                    let parked = result
                                        .ok()
                                        .expect("exact append must repark")
                                        .into_buffered()
                                        .ok()
                                        .unwrap();
                                    assert_eq!(
                                        parked.next_buffered_segment(),
                                        Some((&i.request.session_id, 1))
                                    );
                                    primary
                                        .server
                                        .test_require_window_primary_released(id.pg_id());
                                } else if case == "progress park" {
                                    let Handoff::UnconfirmedAppendRelease(recovery) = result.err().expect("park reply was lost after retry") else {
                                        panic!("unconfirmed park after retry must retain its own evidence");
                                    };
                                    stopped_park = Some(recovery);
                                    primary.server.test_require_window_primary_released(id.pg_id());
                                } else {
                                    let Handoff::Append(stopped) =
                                        result.err().expect("policy must stop")
                                    else {
                                        panic!("policy stop must not become other failure");
                                    };
                                    let stopped = stopped
                                        .into_recovery()
                                        .ok()
                                        .expect("detach policy-stopped exact append evidence");
                                    let (reason, phase) = match case {
                                        "progress capacity" => {
                                            ("NonTransient", "Finish(Retirement")
                                        }
                                        "progress exhausted" => ("Exhausted", "Finish(Retirement"),
                                        "progress cutoff" => ("Cutoff", "Stage("),
                                        _ => unreachable!(),
                                    };
                                    assert_eq!(format!("{:?}", stopped.stop()), reason);
                                    assert!(format!("{:?}", stopped.error()).starts_with(phase));
                                    stopped_append = Some(stopped);
                                }
                                assert_eq!(
                                    delays,
                                    if matches!(case, "progress capacity" | "progress cutoff" | "progress park") {
                                        vec![2]
                                    } else {
                                        vec![2, 4]
                                    }
                                );
                                let count = |kind| {
                                    events
                                        .lock()
                                        .unwrap()
                                        .iter()
                                        .filter(|&&seen| seen == kind)
                                        .count()
                                };
                                assert_eq!(
                                    count(Kind::ObjectStreamSegmentAppendPrepare),
                                    2,
                                    "one allocation and one read-only binding"
                                );
                                assert_eq!(
                                    count(Kind::StagingShardWrite),
                                    before.windows[0].participants.files.len()
                                );
                                let advanced = case != "progress cutoff";
                                assert_eq!(
                                    count(Kind::StagingShardAckRecord),
                                    1 + usize::from(advanced)
                                );
                                assert_eq!(
                                    count(Kind::StagingStreamAppendInstall),
                                    usize::from(advanced)
                                );
                                assert_eq!(
                                    count(Kind::MetadataCommandApplyAndRecord),
                                    5 * usize::from(advanced)
                                );
                                assert_eq!(
                                    count(Kind::MetadataCommandPendingSlotRemove),
                                    match case {
                                        "progress" | "progress exhausted" => 2,
                                        "progress capacity" | "progress park" => 1,
                                        "progress cutoff" => 0,
                                        _ => unreachable!(),
                                    }
                                );
                                assert_eq!(count(Kind::StagingStreamIntroductionInstall), 0);
                            }
                            _ => panic!("{case}: wrong first-body handoff"),
                        }
                        Ok::<_, ()>(None)
                    },
                )
                .unwrap();
            drop(admission);
            let closed = exit.into_finished().ok().unwrap().unwrap();
            assert_eq!(prepares, usize::from(!intro_release));
            let retained = owner(&i);
            if let Some(stopped) = &stopped_append {
                assert_eq!(
                    stopped.subject(),
                    (&i.request.bucket, &i.request.key, &i.request.session_id)
                );
                let intro = retained.subject.id.introduction;
                if case == "progress cutoff" {
                    assert_eq!(format!("{:?}", stopped.stop()), "Cutoff");
                    assert!(format!("{:?}", stopped.error()).starts_with("Stage("));
                    assert!(stopped.command_progress().is_none());
                    let segment = allocation_reply.lock().unwrap().take().unwrap();
                    let mut bytes = ciphertext(&i, &retained).storage_bytes;
                    assert!(stopped.matches_staging(intro, &segment, &bytes));
                    let mut crossed = segment.clone();
                    crossed.segment_index += 1;
                    assert!(!stopped.matches_staging(intro, &crossed, &bytes));
                    bytes[0] ^= 1;
                    assert!(!stopped.matches_staging(intro, &segment, &bytes));
                } else {
                    let expected = if case == "progress capacity" {
                        "NonTransient"
                    } else {
                        "Exhausted"
                    };
                    assert_eq!(format!("{:?}", stopped.stop()), expected);
                    assert!(format!("{:?}", stopped.error()).starts_with("Finish(Retirement"));
                    assert_eq!(stopped.retirement(), Some(crate::node_runtime::pg_store::TerminalSlotRetirementObservation::Unconfirmed));
                    let index = crate::metadata_command::MetadataCommandLogIndex::new(
                        intro.log_index().get() + 1,
                    )
                    .unwrap();
                    with_pg(&i, |pg| {
                        assert!(pg
                            .inspect_complete_pending_command(4, &topology())
                            .unwrap()
                            .is_none());
                        let mut entries = pg
                            .retained_complete_metadata_command_log_entries(
                                4,
                                intro.cluster_epoch(),
                                index,
                                index,
                                &topology(),
                            )
                            .unwrap();
                        assert_eq!(entries.len(), 1);
                        let entry = entries.pop().unwrap();
                        let id = entry.id();
                        let crate::node_runtime::pg_store::command_log::CompleteCommandLogEntryKind::Applied(command) = entry.into_kind() else {
                            panic!("retirement canary requires an applied append");
                        };
                        let digest = command.encode_command().unwrap().command_sha256();
                        assert!(stopped.matches_command(id, digest));
                        assert!(!stopped.matches_command(intro, digest));
                        let mut crossed = digest;
                        crossed[0] ^= 1;
                        assert!(!stopped.matches_command(id, crossed));
                    });
                }
            }
            if intro_release {
                assert!(closed.is_none());
                let stopped = stopped_intro_release.unwrap();
                assert_eq!(stopped.introduction_id(), retained.subject.id.introduction);
                assert_eq!(
                    stopped.subject(),
                    (&i.request.bucket, &i.request.key, &i.request.session_id)
                );
                assert!(
                    matches!(stopped.error(), crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                    crate::StoreError::StorageRpc { operation: "release complete primary section", detail, .. }
                ) if detail.as_str() == "nonempty release acknowledgement"),
                    "{:?}",
                    stopped.error()
                );
                assert_eq!(
                    *events.lock().unwrap(),
                    [Kind::MetadataCommandPgLockRelease]
                );
                primary
                    .server
                    .test_require_window_primary_released(id.pg_id());
                assert_eq!(i.f.observe(), initial.unwrap());
                require_no_payload(&i, &retained);
                continue;
            }
            if case == "progress cutoff" {
                assert!(closed.is_none());
                assert!(retained.references.is_empty());
                assert_eq!(retained.windows.len(), 1);
                with_pg(&i, |pg| {
                    assert!(pg
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .is_none());
                    assert!(pg
                        .list_stream_segments(&i.request.session_id)
                        .unwrap()
                        .is_empty());
                });
                continue;
            }
            if progress || case == "park" {
                assert!(closed.is_none());
                assert_eq!(retained.windows.len(), 2);
                assert_eq!(retained.references.len(), 1);
                let crypto = ciphertext(&i, &retained);
                if matches!(case, "park" | "progress park") {
                    let stopped = stopped_park.unwrap();
                    let intro = retained.subject.id.introduction;
                    let append_id = MetadataCommandId::new(
                        intro.cluster_epoch(),
                        intro.pg_id(),
                        crate::metadata_command::MetadataCommandLogIndex::new(
                            intro.log_index().get() + 1,
                        )
                        .unwrap(),
                    );
                    assert_eq!(stopped.id(), append_id);
                    assert_eq!(
                        stopped.subject(),
                        (&i.request.bucket, &i.request.key, &i.request.session_id)
                    );
                    assert!(
                        matches!(stopped.error(), crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                        crate::StoreError::StorageRpc { operation: "release complete primary section", detail, .. }
                    ) if detail.as_str() == "nonempty release acknowledgement")
                    );
                    with_pg(&i, |pg| {
                        assert!(pg
                            .inspect_complete_pending_command(4, &topology())
                            .unwrap()
                            .is_none());
                        let mut entries = pg
                            .retained_complete_metadata_command_log_entries(
                                4,
                                intro.cluster_epoch(),
                                append_id.log_index(),
                                append_id.log_index(),
                                &topology(),
                            )
                            .unwrap();
                        assert_eq!(entries.len(), 1);
                        let crate::node_runtime::pg_store::command_log::CompleteCommandLogEntryKind::Applied(command) = entries.pop().unwrap().into_kind() else {
                            panic!("expected the applied first append");
                        };
                        let encoded = command.encode_command().unwrap();
                        let sha = encoded.command_sha256();
                        assert!(stopped.matches_command(append_id, sha));
                        let mut crossed = sha;
                        crossed[0] ^= 1;
                        assert!(!stopped.matches_command(append_id, crossed));
                        assert!(!stopped.matches_command(intro, sha));
                    });
                    let trace = events.lock().unwrap();
                    let retired = trace
                        .iter()
                        .position(|&k| k == Kind::MetadataCommandPendingSlotRemove)
                        .unwrap();
                    assert_eq!(trace.last(), Some(&Kind::MetadataCommandPgLockRelease));
                    assert_eq!(
                        trace[retired + 1..]
                            .iter()
                            .filter(|&&kind| kind == Kind::MetadataCommandPgLockRelease)
                            .count(),
                        1
                    );
                    let count = |kind| trace.iter().filter(|&&seen| seen == kind).count();
                    assert_eq!(count(Kind::StagingStreamAppendInstall), 1);
                    assert_eq!(count(Kind::MetadataCommandPendingSlotRemove), 1);
                    assert_eq!(count(Kind::MetadataCommandApplyAndRecord), 5);
                    assert_eq!(
                        count(Kind::StagingShardWrite),
                        retained.windows[0].participants.files.len()
                    );
                }
                for member in 0..5 {
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(id.pg_id().get()).unwrap();
                    let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                    let [segment] = segments.as_slice() else {
                        panic!("one first segment per replica")
                    };
                    assert_eq!(segment.segment_index, 0);
                    assert_eq!(segment.segment_vid, retained.windows[0].start);
                    assert_eq!(segment.segment_crc64, crypto.storage_crc64);
                }
                require_window_payload_with_encryption(
                    &i,
                    &retained.windows[0],
                    &i.upload.as_ref().unwrap().encryption,
                    &crypto,
                    &window_shards(&retained.windows[0], &crypto.storage_bytes),
                    b"data",
                );
                require_no_window_payload(&i, &retained.windows[1]);
                continue;
            }
            require_no_payload(&i, &retained);
            if binding {
                assert!(closed.is_none());
                let stopped = stopped_binding.unwrap();
                assert_eq!(stopped.anchor_id(), retained.subject.id.introduction);
                assert_eq!(
                    stopped.subject(),
                    (&i.request.bucket, &i.request.key, &i.request.session_id)
                );
                let segment = allocation_reply.lock().unwrap().take().unwrap();
                let crypto = ciphertext(&i, &retained);
                assert!(stopped.matches_allocation(&segment, &crypto.storage_bytes));
                let mut crossed = segment.clone();
                crossed.segment_index += 1;
                assert!(!stopped.matches_allocation(&crossed, &crypto.storage_bytes));
                let mut different_bytes = crypto.storage_bytes;
                different_bytes[0] ^= 1;
                assert!(!stopped.matches_allocation(&segment, &different_bytes));
                let expected_operation = if case == "binding release" {
                    "release complete primary section"
                } else {
                    "stream file inspection"
                };
                assert!(
                    matches!(stopped.error(), crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                    crate::StoreError::StorageRpc { operation, .. }
                ) if *operation == expected_operation),
                    "{:?}",
                    stopped.error()
                );
                let mut expected = vec![Kind::ObjectStreamSegmentAppendPrepare; 2];
                if case == "binding release" {
                    expected.push(Kind::MetadataCommandPgLockRelease);
                    primary
                        .server
                        .test_require_window_primary_released(id.pg_id());
                }
                assert_eq!(*events.lock().unwrap(), expected);
                with_pg(&i, |pg| {
                    assert!(pg
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .is_none());
                    assert!(pg
                        .list_stream_segments(&i.request.session_id)
                        .unwrap()
                        .is_empty());
                });
                continue;
            }
            if case == "allocation" {
                assert!(closed.is_none());
                let stopped = stopped_allocation.unwrap();
                let digest = lost_allocation_digest.lock().unwrap().take().unwrap();
                let crypto = ciphertext(&i, &retained);
                assert_eq!(stopped.introduction_id(), retained.subject.id.introduction);
                assert_eq!(
                    stopped.subject(),
                    (&i.request.bucket, &i.request.key, &i.request.session_id)
                );
                assert!(
                    stopped
                        .error()
                        .to_string()
                        .contains("read metadata command session RPC response"),
                    "{:?}",
                    stopped.error()
                );
                assert!(stopped.matches_attempt(digest, &crypto.storage_bytes));
                let mut crossed = digest;
                crossed[0] ^= 1;
                assert!(!stopped.matches_attempt(crossed, &crypto.storage_bytes));
                let mut wrong_bytes = crypto.storage_bytes;
                wrong_bytes[0] ^= 1;
                assert!(!stopped.matches_attempt(digest, &wrong_bytes));
                assert_eq!(
                    *events.lock().unwrap(),
                    [Kind::ObjectStreamSegmentAppendPrepare]
                );
                with_pg(&i, |pg| {
                    assert!(pg
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .is_none());
                    assert!(pg
                        .list_stream_segments(&i.request.session_id)
                        .unwrap()
                        .is_empty());
                });
                continue;
            }
            let (reason, cleanup) = closed.unwrap();
            match case {
                "preparation" => assert_eq!(
                    reason.into_preparation().unwrap(),
                    "first-part encryption declined"
                ),
                "geometry" => assert!(reason
                    .into_preparation()
                    .unwrap_err()
                    .to_string()
                    .contains("first segment ciphertext length")),
                _ => unreachable!(),
            }
            assert_eq!(
                *events.lock().unwrap(),
                [Kind::MetadataCommandPgLockRelease]
            );
            assert_eq!(i.f.observe(), initial.unwrap());
            let exact_subject = (&i.request.bucket, &i.request.key, &i.request.session_id);
            match cleanup {
                Ok(cleanup) => {
                    assert!(!lost_reply);
                    assert_eq!(cleanup.introduction_id(), retained.subject.id.introduction);
                    assert_eq!(cleanup.subject(), exact_subject);
                }
                Err(recovery) => {
                    assert!(lost_reply);
                    assert_eq!(recovery.introduction_id(), retained.subject.id.introduction);
                    assert_eq!(recovery.subject(), exact_subject);
                    assert!(matches!(
                        recovery.error(),
                        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                            crate::StoreError::StorageRpc {
                                operation: "release complete primary section",
                                ..
                            }
                        )
                    ));
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_first_body_intermediate_recovery_unix_tls() {
    use crate::node_runtime::pg_store::command_log::RemoteUploadPartFirstBodyHandoff as Handoff;
    use crate::node_runtime::pg_store::{ApplicationObservation as Apply, PublicationObservation};

    for tls in [false, true] {
        for (fault, phase) in [
            (Kind::StagingStreamAppendPrepare, "Preparation"),
            (Kind::StagingStreamAppendInstall, "Installation"),
            (Kind::MetadataCommandApplyAndRecord, "Application"),
        ] {
            let i = encrypted_fixture(multipart_target(), tls);
            seed(&i);
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let pgid = i.f.context.id().pg_id();
            let target_node = if fault == Kind::MetadataCommandApplyAndRecord {
                1
            } else {
                4
            };
            let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let allocation = Arc::new(std::sync::Mutex::new(None));
            let prepared = Arc::new(std::sync::Mutex::new(None));
            let trace = Arc::new(std::sync::Mutex::new(Vec::new()));
            for peer in &i.f.remote {
                let node = peer.node.as_u32();
                let (armed, allocation, prepared, trace) = (
                    Arc::clone(&armed),
                    Arc::clone(&allocation),
                    Arc::clone(&prepared),
                    Arc::clone(&trace),
                );
                peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                    if !armed.load(Ordering::SeqCst) { return; }
                    if kind == Kind::ObjectStreamSegmentAppendPrepare {
                        let body = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                        if body.starts_with(b"SALR") {
                            let digest = body[6..38].try_into().unwrap();
                            let segment = rpc::complete_stream_allocation::decode_response(&body, digest).unwrap();
                            assert!(allocation.lock().unwrap().replace(segment).is_none());
                        }
                    }
                    if matches!(kind, Kind::StagingShardAckRecord | Kind::StagingStreamAppendPrepare | Kind::StagingStreamAppendInstall | Kind::MetadataCommandPublicationStart | Kind::MetadataCommandApplyAndRecord | Kind::MetadataCommandPendingSlotRemove) {
                        trace.lock().unwrap().push((node, kind));
                    }
                    if kind == Kind::StagingStreamAppendPrepare {
                        let body = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                        assert_eq!(&body[..4], b"SAPR");
                        let command = rpc::complete_applied::decode(&body[38..]).unwrap();
                        let context = ContextualCommand::decode_command(command.command, command.checksum, &topology()).unwrap();
                        assert!(prepared.lock().unwrap().replace((context.id(), checksum::sha256::digest(command.command))).is_none());
                    }
                    if node == target_node && kind == fault {
                        assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                        if kind == Kind::MetadataCommandApplyAndRecord {
                            crate::node_runtime::server::StorageNodeServer::test_lose_application_reply();
                        } else {
                            crate::node_runtime::server::StorageNodeServer::test_lose_stream_append_reply();
                        }
                    }
                }));
            }
            let crate::StreamUploadTarget::UploadPart { part_number, .. } = i.request.target else {
                unreachable!();
            };
            let authorized =
                crate::MultipartUploadPartCandidate::from_record(i.upload.clone().unwrap())
                    .into_authorized_part(part_number);
            let exit = admission
                .active_multipart_object_route(&i.request.bucket, &i.request.key)
                .unwrap()
                .with_authorized_upload_part_introduction_scope(
                    authorized,
                    &i.request.session_id,
                    |scope| {
                        let route = scope.authorized_upload_part_fanout_route().unwrap();
                        let mut ingress = route.open_authorized_upload_part_ingress(scope).unwrap();
                        let (result, ()) = ingress
                            .run_first_body(
                                std::num::NonZeroU64::new(4),
                                |_| Ok::<_, ()>(()),
                                &mut |session| {
                                    assert_eq!(session, &i.request.session_id);
                                    assert!(!armed.swap(true, Ordering::SeqCst));
                                    true
                                },
                                &mut |context| {
                                    let crypto = ciphertext(&i, &owner(&i));
                                    assert_eq!(context.segment_index(), 0);
                                    assert!(context
                                        .matches_encryption_and_length(&crypto.encryption, 4));
                                    Ok::<_, ()>((crypto.storage_bytes, crypto.payload_crc64))
                                },
                            )
                            .ok()
                            .unwrap()
                            .unwrap();
                        let Handoff::Append(retry) = result
                            .err()
                            .expect("successful reply was lost")
                            .into_request_handoff()
                        else {
                            panic!("expected exact {phase} owner");
                        };
                        let before = trace.lock().unwrap().clone();
                        let clock = crate::clock::test_time_override_guard(
                            crate::clock::current_time_millis(),
                        );
                        let stopped = retry
                            .test_finish_bounded_with_wait(|delay| {
                                assert_eq!(delay, Duration::from_millis(2));
                                clock.set(u64::MAX);
                            })
                            .err()
                            .unwrap()
                            .into_stopped()
                            .ok()
                            .unwrap();
                        drop(clock);
                        assert_eq!(format!("{:?}", stopped.stop()), "Cutoff");
                        assert!(format!("{:?}", stopped.error())
                            .starts_with(&format!("Finish({phase}")));
                        let detached = (*stopped).into_recovery().ok().unwrap();
                        assert_eq!(
                            *trace.lock().unwrap(),
                            before,
                            "stop and detachment must dispatch no append work"
                        );
                        Ok::<_, ()>(detached)
                    },
                )
                .unwrap();
            drop(admission);
            let detached = exit.into_finished().ok().unwrap().unwrap();
            let retained = owner(&i);
            let segment = allocation.lock().unwrap().take().unwrap();
            let (id, sha) = prepared.lock().unwrap().take().unwrap();
            let intro = retained.subject.id.introduction;
            assert_eq!(
                detached.subject(),
                (&i.request.bucket, &i.request.key, &i.request.session_id)
            );
            let mut expected_trace = vec![(4, Kind::StagingStreamAppendPrepare)];
            if fault == Kind::StagingStreamAppendPrepare {
                assert!(detached.command_progress().is_none());
                assert!(
                    !detached.matches_command(id, sha),
                    "a lost prepare reply does not bind a command on the sender"
                );
                assert!(detached.matches_acknowledged(intro, &segment));
                let mut crossed = segment.clone();
                crossed.segment_vid =
                    crate::GenerationId::new(segment.segment_vid.get() + 1).unwrap();
                assert!(!detached.matches_acknowledged(intro, &crossed));
            } else {
                expected_trace.push((4, Kind::StagingStreamAppendInstall));
                assert!(detached.matches_command(id, sha));
                let mut crossed = sha;
                crossed[0] ^= 1;
                assert!(!detached.matches_command(id, crossed));
                assert!(!detached.matches_command(intro, sha));
            }
            let publication = fault == Kind::MetadataCommandApplyAndRecord;
            if publication {
                expected_trace.extend([
                    (4, Kind::MetadataCommandPublicationStart),
                    (0, Kind::MetadataCommandApplyAndRecord),
                    (4, Kind::MetadataCommandApplyAndRecord),
                    (1, Kind::MetadataCommandApplyAndRecord),
                ]);
                let (marker, applications) = detached.test_publication_observations().unwrap();
                assert_eq!(marker, PublicationObservation::MarkerConfirmed);
                assert_eq!(
                    *applications,
                    std::collections::BTreeMap::from([
                        (NodeId::new(0), Apply::Applied),
                        (NodeId::new(4), Apply::Applied),
                        (NodeId::new(1), Apply::Unconfirmed),
                    ])
                );
            } else if fault == Kind::StagingStreamAppendInstall {
                assert_eq!(
                    format!("{:?}", detached.test_installation_observation().unwrap()),
                    "Unconfirmed"
                );
            }
            let trace = trace.lock().unwrap();
            assert_eq!(
                trace
                    .iter()
                    .filter(|(_, kind)| *kind == Kind::StagingShardAckRecord)
                    .count(),
                1
            );
            assert_eq!(
                trace
                    .iter()
                    .copied()
                    .filter(|(_, kind)| *kind != Kind::StagingShardAckRecord)
                    .collect::<Vec<_>>(),
                expected_trace
            );
            with_pg(&i, |pg| {
                let slot = pg.inspect_complete_pending_command(4, &topology()).unwrap();
                if fault == Kind::StagingStreamAppendPrepare {
                    assert!(slot.is_none());
                } else {
                    let slot = slot.unwrap();
                    assert_eq!(slot.id, id);
                    assert_eq!(slot.publication_started, publication);
                }
            });
            for node in 0..5 {
                let store = i.f.node(NodeId::new(node));
                let pg = store.get_pg(pgid.get()).unwrap();
                let applied = publication && matches!(node, 0 | 1 | 4);
                assert_eq!(
                    pg.list_stream_segments(&i.request.session_id)
                        .unwrap()
                        .len(),
                    usize::from(applied)
                );
                if applied {
                    let mut entries = pg
                        .retained_complete_metadata_command_log_entries(
                            node,
                            id.cluster_epoch(),
                            id.log_index(),
                            id.log_index(),
                            &topology(),
                        )
                        .unwrap();
                    assert_eq!(entries.len(), 1);
                    let crate::node_runtime::pg_store::command_log::CompleteCommandLogEntryKind::Applied(command) = entries.pop().unwrap().into_kind() else {
                        panic!("successful apply must survive a lost reply");
                    };
                    assert_eq!(command.encode_command().unwrap().command_sha256(), sha);
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_empty_upload_part_eof_unix_tls() {
    for tls in [false, true] {
        for (crossed, lost_release) in [(false, false), (true, false), (false, true), (true, true)]
        {
            let target = if crossed {
                StagingTarget::StreamPut
            } else {
                multipart_target()
            };
            let config = checksum::MultipartChecksumConfig::new(
                checksum::ChecksumAlgorithm::Crc64nvme,
                None,
            )
            .unwrap();
            let i = encrypted_with_upload_checksum(
                target,
                std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                Some(config),
            );
            seed(&i);
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let base = i.f.context.id();
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let replicas: Vec<_> =
                i.f.remote
                    .iter()
                    .filter(|peer| peer.node != primary.node)
                    .map(|peer| peer.client.as_ref())
                    .collect();
            let events = Arc::new(std::sync::Mutex::new(Vec::new()));
            let parked = with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(base.pg_id(), base.cluster_epoch())
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let (window, ()) = route
                    .prepare_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &replicas,
                        None,
                        |_| Ok::<_, ()>(()),
                    )
                    .ok()
                    .unwrap()
                    .unwrap()
                    .finish()
                    .unwrap_or_else(|error| panic!("{}", error.error()));
                let introduction = window.id();
                let retained = owner(&i);
                let before = i.f.observe();
                for peer in &i.f.remote {
                    let events = Arc::clone(&events);
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if matches!(
                                kind,
                                Kind::MetadataCommandPgLockRelease
                                    | Kind::ObjectStreamSegmentAppendPrepare
                                    | Kind::StagingShardWrite
                                    | Kind::StagingShardAckRecord
                            ) {
                                events.lock().unwrap().push(kind);
                            }
                            if lost_release && kind == Kind::MetadataCommandPgLockRelease {
                                frame.payload = rpc::encode_storage_rpc_success_response(
                                    b"lost release receipt",
                                );
                            }
                        }));
                }
                let parked = window.park_empty_upload_part();
                if crossed || lost_release {
                    let failure = parked.err().expect("cannot park without exact release");
                    let subject = (&i.request.bucket, &i.request.key, &i.request.session_id);
                    let recovery = if crossed {
                        assert!(failure
                            .error()
                            .to_string()
                            .contains("requires an UploadPart introduction"));
                        assert!(events.lock().unwrap().is_empty());
                        primary
                            .server
                            .test_require_window_primary_held(base.pg_id());
                        let rejected = failure.into_wrong_target().ok().unwrap();
                        match wait_for_primary_release(primary, base.pg_id(), || {
                            rejected.into_cleanup()
                        }) {
                            Ok(cleanup) => {
                                assert!(!lost_release);
                                assert_eq!(cleanup.introduction_id(), introduction);
                                assert_eq!(cleanup.subject(), subject);
                                None
                            }
                            Err(recovery) => {
                                assert!(lost_release);
                                Some(recovery)
                            }
                        }
                    } else {
                        Some(failure.into_wrong_target().err().expect(
                            "a failed initial release must not offer a second release attempt",
                        ))
                    };
                    if let Some(recovery) = recovery {
                        assert_eq!(recovery.introduction_id(), introduction);
                        assert_eq!(recovery.subject(), subject);
                        assert!(matches!(
                            recovery.error(),
                            crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                crate::StoreError::StorageRpc {
                                    operation: "release complete primary section",
                                    ..
                                }
                            )
                        ));
                    }
                    assert_eq!(
                        *events.lock().unwrap(),
                        [Kind::MetadataCommandPgLockRelease]
                    );
                    assert_eq!(i.f.observe(), before);
                    require_no_payload(&i, &retained);
                    return Ok(None);
                }
                let parked = parked.unwrap_or_else(|failure| panic!("{}", failure.error()));
                assert_eq!(
                    *events.lock().unwrap(),
                    [Kind::MetadataCommandPgLockRelease]
                );
                primary
                    .server
                    .test_require_window_primary_released(base.pg_id());
                assert_eq!(i.f.observe(), before);
                require_no_payload(&i, &retained);
                Ok(Some((parked, retained, introduction)))
            })
            .unwrap()
            .unwrap();
            drop(admission);
            let Some((parked, retained, introduction)) = parked else {
                continue;
            };
            let bucket_pg = PgId::new(topology().bucket_pg_for(&i.request.bucket));
            let bucket_node =
                i.f.node(i.f.map.pg_route(bucket_pg).unwrap().primary_node_id());
            let proofs = || {
                bucket_node
                    .get_pg(bucket_pg.get())
                    .unwrap()
                    .durable_bucket_write_reservations(&i.request.bucket)
                    .unwrap()
            };
            let before = proofs();
            let mut proof = None;
            let crc = checksum::crc64::checksum(&[]);
            let fresh = i.f.handle.admit_current_route().unwrap();
            let confirmed = parked
                .finish(&fresh, |snapshot| {
                    assert!(proof.is_none());
                    assert_eq!(
                        (snapshot.staged_size, snapshot.staged_payload_crc64),
                        (0, crc)
                    );
                    proof = Some(BucketWriteReservationProof::from(
                        proofs()
                            .iter()
                            .find(|record| !before.contains(record))
                            .unwrap(),
                    ));
                    Ok::<_, ()>(crate::PreparedStreamPartCommit {
                        value: "empty part",
                        last_modified: u64::MAX,
                        checksum: Some(crate::ChecksumBytes::new(crc.to_be_bytes()).unwrap()),
                    })
                })
                .unwrap();
            assert_eq!(confirmed.outcome.value, "empty part");
            assert!(confirmed.section_release_error.is_none());
            assert_eq!(proofs(), before);
            require_parked_part_publication(
                &i,
                MetadataCommandId::new(
                    introduction.cluster_epoch(),
                    introduction.pg_id(),
                    crate::metadata_command::MetadataCommandLogIndex::new(
                        introduction.log_index().get() + 1,
                    )
                    .unwrap(),
                ),
                &retained,
                &proof.unwrap(),
                &[],
                confirmed.outcome.last_modified,
            );
            require_no_payload(&i, &retained);
            assert!(events
                .lock()
                .unwrap()
                .iter()
                .all(|kind| *kind == Kind::MetadataCommandPgLockRelease));
        }
    }
}

fn buffered_put_handoff(abort: bool) {
    use std::cell::Cell;
    for tls in [false, true] {
        let cases: &[_] = if abort {
            &[(false, false)]
        } else {
            &[(false, false), (true, false), (false, true)]
        };
        for &(canceled, lose_ack) in cases {
            let i = encrypted_fixture(StagingTarget::StreamPut, tls);
            seed(&i);
            let _running: Vec<_> = i.f.remote.iter().map(serve).collect();
            let admission = i.f.handle.admit_current_route().unwrap();
            let base_id = i.f.context.id();
            let primary = i.f.remote(NodeId::new(4)).unwrap();
            let replicas: Vec<_> =
                i.f.remote
                    .iter()
                    .filter(|p| p.node != primary.node)
                    .map(|p| p.client.as_ref())
                    .collect();
            let mut retained = None;
            let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
            let parked = with_scope(&i, &admission, |scope| {
                let route = admission
                    .complete_fanout_route(base_id.pg_id(), base_id.cluster_epoch())
                    .unwrap();
                let session = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                let iteration = route
                    .prepare_remote_stream_introduction_iteration(
                        scope,
                        (&primary.client, &session),
                        &replicas,
                        None,
                        |_| Ok::<_, &str>(()),
                    )
                    .ok()
                    .expect("admit buffered PUT iteration")
                    .expect("accept fixture PUT");
                let (window, ()) = iteration
                    .finish()
                    .unwrap_or_else(|error| panic!("{}", error.error()));
                let intro_id = window.id();
                let first = owner(&i);
                let events = Arc::new(std::sync::Mutex::new(Vec::new()));
                let ack_fault = Arc::new(std::sync::atomic::AtomicBool::new(lose_ack));
                for peer in &i.f.remote {
                    let events = Arc::clone(&events);
                    let ack_fault = Arc::clone(&ack_fault);
                    peer.server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if matches!(
                                kind,
                                Kind::MetadataCommandPgLockRelease
                                    | Kind::ObjectStreamSegmentAppendPrepare
                                    | Kind::StagingShardWrite
                                    | Kind::StagingShardAckRecord
                            ) {
                                events.lock().unwrap().push(kind);
                            }
                            if kind == Kind::StagingShardAckRecord
                                && ack_fault.swap(false, Ordering::SeqCst)
                            {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .is_ok());
                                frame.payload = rpc::encode_storage_rpc_error_response(
                                    &rpc::StorageRpcErrorResponse {
                                        code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                        message: "buffered promotion acknowledgement reply fault"
                                            .into(),
                                    },
                                )
                                .unwrap();
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }
                        }));
                }
                let created = Cell::new(0);
                let prepared = Cell::new(0);
                let result = window.promote_buffered_put(
                    4,
                    |id| {
                        assert_eq!(*id, i.request.session_id);
                        assert_eq!(created.replace(1), 0);
                        assert!(
                            events.lock().unwrap().is_empty(),
                            "first effects preceded cleanup arming"
                        );
                        !canceled
                    },
                    |context| {
                        assert!(!canceled, "canceled PUT attempted encryption");
                        assert_eq!(created.get(), 1);
                        assert_eq!(prepared.replace(1), 0);
                        assert_eq!(context.segment_index(), 0);
                        crypto.encrypt_standard_segment_for_subject(context.subject(), 0, b"data");
                        Ok::<_, &str>((crypto.storage_bytes.clone(), crypto.payload_crc64))
                    },
                );
                let mut canceled_custody = None;
                let parked = if lose_ack {
                    let failure = result
                        .err()
                        .expect("acknowledgement reply fault must be visible");
                    assert!(!ack_fault.load(Ordering::SeqCst));
                    let retry = failure
                        .into_retry()
                        .ok()
                        .expect("retain exact physical retry");
                    let parked = retry
                        .resume()
                        .ok()
                        .expect("retry parks the original first append");
                    Some(parked)
                } else {
                    let outcome = result.ok().expect("candidate buffered PUT must not fail");
                    if canceled {
                        let canceled = outcome
                            .into_parked()
                            .err()
                            .expect("a bare false must return confirmed introduction custody");
                        assert_eq!(canceled.session_id(), &i.request.session_id);
                        assert_eq!(canceled.introduction_id(), intro_id);
                        // This callback deliberately did not install a guard.
                        // Read the retained session using the returned identity.
                        with_pg(&i, |pg| {
                            assert_eq!(
                                pg.get_stream_upload(canceled.session_id())
                                    .unwrap()
                                    .session_id,
                                *canceled.session_id()
                            );
                        });
                        canceled_custody = Some(canceled);
                        None
                    } else {
                        Some(
                            outcome
                                .into_parked()
                                .ok()
                                .expect("successful append must park"),
                        )
                    }
                };
                assert_eq!(created.get(), 1);
                assert_eq!(prepared.get(), usize::from(!canceled));
                let effects = events.lock().unwrap();
                if canceled {
                    assert!(parked.is_none());
                    assert_eq!(*effects, [Kind::MetadataCommandPgLockRelease]);
                    assert_eq!(owner(&i), first);
                    require_no_payload(&i, &first);
                    with_pg(&i, |pg| {
                        assert_eq!(
                            pg.get_stream_upload(&i.request.session_id)
                                .unwrap()
                                .next_segment_vid,
                            first.windows[0].start
                        );
                        assert!(pg
                            .list_stream_segments(&i.request.session_id)
                            .unwrap()
                            .is_empty());
                    });
                } else {
                    assert_eq!(
                        effects
                            .iter()
                            .filter(|&&kind| kind == Kind::StagingShardWrite)
                            .count(),
                        first.windows[0].participants.files.len(),
                        "no confirmed file is sent twice"
                    );
                    assert_eq!(
                        effects
                            .iter()
                            .filter(|&&kind| kind == Kind::StagingShardAckRecord)
                            .count(),
                        1 + usize::from(lose_ack)
                    );
                    assert_eq!(
                        parked
                            .as_ref()
                            .unwrap()
                            .observation()
                            .prefix
                            .applied_log_index,
                        intro_id.log_index().get() + 1
                    );
                    let first_write = effects
                        .iter()
                        .position(|kind| *kind == Kind::StagingShardWrite)
                        .unwrap();
                    assert!(effects[..first_write].contains(&Kind::MetadataCommandPgLockRelease));
                    assert_eq!(effects.last(), Some(&Kind::MetadataCommandPgLockRelease));
                    let next = owner(&i);
                    assert_eq!(next.windows.len(), 2);
                    require_no_window_payload(&i, &next.windows[1]);
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(intro_id.pg_id().get()).unwrap();
                        let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                        assert_eq!(segments.len(), 1);
                        assert_eq!(segments[0].segment_vid, first.windows[0].start);
                        assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                    }
                }
                drop(effects);
                // The introduction's session still exists here. Its Drop
                // cannot explain successful reacquisition of the same PG.
                let next = primary
                    .client
                    .open_complete_fanout_primary(&route, deadline())
                    .unwrap();
                next.borrow_complete_primary(
                    &primary.client,
                    base_id.pg_id(),
                    base_id.cluster_epoch(),
                    deadline(),
                )
                .unwrap()
                .release_until()
                .unwrap();
                if let Some(custody) = canceled_custody {
                    assert_eq!(custody.introduction_id(), intro_id);
                }
                retained = Some(first);
                Ok(parked)
            })
            .unwrap()
            .unwrap();
            drop(admission);
            let fresh = i.f.handle.admit_current_route().unwrap();
            if let Some(parked) = parked {
                parked.require_resume_admission(&fresh).unwrap();
                assert_eq!(
                    parked.next_buffered_segment(),
                    Some((&i.request.session_id, 1))
                );
                let retained = retained.as_ref().unwrap();
                require_payload(
                    &i,
                    retained,
                    &crypto,
                    &shards(retained, &crypto.storage_bytes),
                );
                let owner_after_first = owner(&i);
                let first_prefix = parked.observation().prefix.applied_log_index;
                let mut next_crypto = crate::tests::sse_s3_segment_test_fixture(b"next", 1);
                let encrypt_calls = Cell::new(0);
                let buffer = b"next".to_vec();
                let callback_calls = &encrypt_calls;
                let next = &mut next_crypto;
                let started = i.f.observe();
                // A reply fault before reopen has no effect on the already-
                // buffered bytes moved into the request's one-shot callback.
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|kind, frame| {
                        if kind == Kind::MetadataCommandReplicaState {
                            frame.payload = rpc::encode_storage_rpc_success_response(
                                b"invalid promoted PUT reopen reply",
                            );
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let reopen = parked
                    .append_buffered(&fresh, 4, move |context| {
                        assert_eq!(context.segment_index(), 1);
                        assert_eq!(callback_calls.replace(1), 0);
                        next.encrypt_standard_segment_for_subject(context.subject(), 1, &buffer);
                        Ok::<_, &str>((next.storage_bytes.clone(), next.payload_crc64))
                    })
                    .err()
                    .expect("malformed reopen must not append")
                    .into_reopen()
                    .expect("failure must retain the uncalled buffered segment");
                assert_eq!(encrypt_calls.get(), 0);
                assert_eq!(i.f.observe(), started);
                drop(fresh);

                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(|_, _| {}));
                let next_admission = i.f.handle.admit_current_route().unwrap();
                let parked = reopen
                    .retry(&next_admission)
                    .expect("retry appends the original second buffer");
                assert_eq!(encrypt_calls.get(), 1);
                assert_eq!(
                    parked.next_buffered_segment(),
                    Some((&i.request.session_id, 2))
                );
                assert_eq!(
                    parked.observation().prefix.applied_log_index,
                    first_prefix + 1
                );
                drop(next_admission);

                let after = owner(&i);
                assert_eq!(&after.windows[..2], &owner_after_first.windows);
                assert_eq!(after.windows.len(), 3);
                for member in 0..5 {
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(base_id.pg_id().get()).unwrap();
                    let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                    assert_eq!(segments.len(), 2);
                    assert_eq!(segments[0].segment_vid, after.windows[0].start);
                    assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                    assert_eq!(segments[1].segment_vid, after.windows[1].start);
                    assert_eq!(segments[1].segment_crc64, next_crypto.storage_crc64);
                }
                require_window_payload(
                    &i,
                    &after.windows[1],
                    &next_crypto,
                    &window_shards(&after.windows[1], &next_crypto.storage_bytes),
                    b"next",
                );
                require_no_window_payload(&i, &after.windows[2]);
                if abort {
                    let before = i.f.observe();
                    let faults = Arc::new(std::sync::atomic::AtomicBool::new(true));
                    let fired = Arc::clone(&faults);
                    let prefix = parked.observation().prefix;
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::MetadataCommandReplicaState
                                && fired.swap(false, Ordering::SeqCst)
                            {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .is_ok());
                                frame.payload = rpc::encode_storage_rpc_success_response(
                                    b"invalid abort confirmation",
                                );
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }
                        }));
                    let admission = i.f.handle.admit_current_route().unwrap();
                    let failure = match parked.reopen_put_abort(&admission) {
                        Ok(_) => panic!("malformed window reply reopened abort"),
                        Err(failure) => failure,
                    };
                    assert!(!faults.load(Ordering::SeqCst));
                    assert_eq!(i.f.observe(), before);
                    drop(admission);
                    let fresh = i.f.handle.admit_current_route().unwrap();
                    let abort = failure
                        .retry(&fresh)
                        .unwrap_or_else(|error| panic!("{}", error.error()));
                    assert_eq!(abort.test_observation().prefix, prefix);
                    primary
                        .server
                        .test_require_window_primary_held(base_id.pg_id());
                    assert_eq!(i.f.observe(), before);
                    require_window_payload(
                        &i,
                        &after.windows[0],
                        &crypto,
                        &window_shards(&after.windows[0], &crypto.storage_bytes),
                        b"data",
                    );
                    require_window_payload(
                        &i,
                        &after.windows[1],
                        &next_crypto,
                        &window_shards(&after.windows[1], &next_crypto.storage_bytes),
                        b"next",
                    );
                    require_no_window_payload(&i, &after.windows[2]);
                    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let count = Arc::clone(&attempts);
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                            if kind == Kind::StagingParkedPutAbortInstall {
                                let reply =
                                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                                        .unwrap()
                                        .expect("receiver did not install the abort");
                                let replacement = match count.fetch_add(1, Ordering::SeqCst) {
                                    0 => rpc::encode_storage_rpc_success_response(
                                        b"lost exact abort reply",
                                    ),
                                    1 => {
                                        // Preserve PAIC magic/version and exact request hash.
                                        let (binding, command) = reply.split_at(38);
                                        let original =
                                            rpc::complete_applied::decode(command).unwrap();
                                        let context = ContextualCommand::decode_command(
                                            original.command,
                                            original.checksum,
                                            &topology(),
                                        )
                                        .unwrap()
                                        .test_cross_parked_abort_manifest(tls);
                                        let changed = context.encode_command().unwrap();
                                        assert_ne!(changed.checksum_crc64(), original.checksum);
                                        let carrier = rpc::complete_applied::encode(
                                            rpc::complete_applied::BorrowedRequest {
                                                command: changed.bytes(),
                                                checksum: changed.checksum_crc64(),
                                                ..original
                                            },
                                        )
                                        .unwrap();
                                        rpc::encode_storage_rpc_success_response(
                                            &[binding, &carrier].concat(),
                                        )
                                    }
                                    _ => return,
                                };
                                frame.payload = replacement;
                                rpc::set_storage_rpc_response_connection_reusable(
                                    &mut frame.payload,
                                    true,
                                )
                                .unwrap();
                            }
                        }));
                    let bound = abort
                        .bind_installation()
                        .unwrap_or_else(|failed| panic!("{}", failed.error()));
                    assert_eq!(i.f.observe(), before);
                    assert_eq!(attempts.load(Ordering::SeqCst), 0);
                    let failure = match bound.install() {
                        Ok(_) => panic!("invalid abort confirmation cannot establish installation"),
                        Err(failure) => failure,
                    };
                    assert!(failure.may_have_installed());
                    assert_eq!(attempts.load(Ordering::SeqCst), 1);
                    let pending = i.f.observe();
                    assert_eq!(pending[..4], before[..4]);
                    assert_ne!(pending[4], before[4]);
                    primary
                        .server
                        .test_require_window_primary_held(base_id.pg_id());
                    let failure = match failure.retry() {
                        Ok(_) => panic!("resealed abort manifest cannot establish installation"),
                        Err(failure) => failure,
                    };
                    assert!(failure.may_have_installed());
                    assert!(
                        failure
                            .error()
                            .to_string()
                            .contains("differs from the exact unstarted pending slot"),
                        "{}",
                        failure.error()
                    );
                    assert_eq!(attempts.load(Ordering::SeqCst), 2);
                    assert_eq!(i.f.observe(), pending);
                    let installed = failure
                        .retry()
                        .unwrap_or_else(|failed| panic!("{}", failed.error()));
                    assert_eq!(attempts.load(Ordering::SeqCst), 3);
                    assert_eq!(
                        installed.id().log_index().get(),
                        prefix.applied_log_index + 1
                    );
                    assert_eq!(
                        i.f.observe(),
                        pending,
                        "exact retry must not rewrite the slot"
                    );
                    assert_eq!(
                        owner(&i),
                        after,
                        "installation alone cannot close the owner"
                    );
                    let node = i.f.node(NodeId::new(4));
                    let pg = node.get_pg(base_id.pg_id().get()).unwrap();
                    let slot = pg
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .unwrap();
                    assert_eq!(slot.id, installed.id());
                    assert!(!slot.publication_started);
                    assert_eq!(
                        pg.list_stream_segments(&i.request.session_id)
                            .unwrap()
                            .len(),
                        2
                    );
                    let creation = pg
                        .get_stream_upload(&i.request.session_id)
                        .unwrap()
                        .bucket_write_reservation
                        .unwrap();
                    assert_ne!(
                        creation.reservation_id, i.proof.reservation_id,
                        "the live introduction acquires its own creation proof"
                    );
                    drop(pg);
                    let bucket_pg = PgId::new(topology().bucket_pg_for(&creation.bucket));
                    let bucket_primary =
                        i.f.map
                            .metadata_pg_primary_node_for_retained_cleanup(
                                creation.cluster_epoch,
                                bucket_pg,
                            )
                            .unwrap()
                            .node_id();
                    let bucket_reservations = || {
                        i.f.node(bucket_primary)
                            .get_pg(bucket_pg.get())
                            .unwrap()
                            .durable_bucket_write_reservations(&creation.bucket)
                            .unwrap()
                    };
                    let creation_proof_present = || {
                        bucket_reservations()
                            .iter()
                            .any(|proof| creation.matches_record(proof))
                    };
                    assert!(creation_proof_present());
                    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
                    for peer in &i.f.remote {
                        let node = peer.node.as_u32();
                        let events = Arc::clone(&events);
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                use Kind::{
                                    MetadataCommandApplyAndRecord as Apply,
                                    MetadataCommandPendingSlotRemove as Retire,
                                    MetadataCommandPublicationStart as Publish,
                                };
                                if !matches!(kind, Publish | Apply | Retire) {
                                    return;
                                }
                                let mut events = events.lock().unwrap();
                                assert!(
                                    rpc::decode_storage_rpc_response_payload(&frame.payload)
                                        .unwrap()
                                        .is_ok(),
                                    "node {node} rejected {kind:?}"
                                );
                                let first = !events.contains(&(node, kind));
                                events.push((node, kind));
                                if first
                                    && matches!((node, kind), (4, Publish | Retire) | (2, Apply))
                                {
                                    frame.payload = rpc::encode_storage_rpc_success_response(
                                        b"lost abort phase confirmation",
                                    );
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            }));
                    }
                    use Kind::{
                        MetadataCommandApplyAndRecord as Apply,
                        MetadataCommandPendingSlotRemove as Retire,
                        MetadataCommandPublicationStart as Publish,
                    };
                    let expected_events = [
                        (4, Publish),
                        (4, Publish),
                        (0, Apply),
                        (4, Apply),
                        (1, Apply),
                        (2, Apply),
                        (2, Apply),
                        (3, Apply),
                        (4, Retire),
                        (4, Retire),
                    ];
                    let failure = installed.finish().err().unwrap();
                    assert!(failure.error().to_string().contains("publication marker"));
                    assert_eq!(*events.lock().unwrap(), expected_events[..1]);
                    let failure = failure.retry().err().unwrap();
                    assert!(failure.error().to_string().contains("replica application"));
                    assert_eq!(*events.lock().unwrap(), expected_events[..6]);
                    assert!(creation_proof_present());
                    use crate::node_runtime::pg_store::CompleteTerminalHandoff;
                    let release_attempts = std::rc::Rc::new(Cell::new(0));
                    let release_probe = |count: &std::rc::Rc<Cell<usize>>| {
                        let count = std::rc::Rc::clone(count);
                        move |id| {
                            assert_eq!(id, slot.id);
                            count.set(count.get() + 1);
                            Ok(())
                        }
                    };
                    let failure = CompleteTerminalHandoff::test_with_after_reservation_release(
                        release_probe(&release_attempts),
                        || {
                            CompleteTerminalHandoff::test_with_lost_reservation_release_reply(
                                || failure.retry(),
                            )
                        },
                    )
                    .err()
                    .unwrap();
                    assert_eq!(release_attempts.get(), 1);
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("creation reservation release"));
                    assert_eq!(*events.lock().unwrap(), expected_events[..8]);
                    assert!(!creation_proof_present());
                    assert!(
                        bucket_reservations()
                            .iter()
                            .any(|proof| i.proof.matches_record(proof)),
                        "release must preserve the independently seeded reservation"
                    );
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(base_id.pg_id().get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        assert_eq!(append::load(&pg, &after), close::expected_closed(&after));
                        assert!(matches!(
                            pg.get_stream_upload(&i.request.session_id),
                            Err(crate::MetadataError::StreamSessionNotFound { .. })
                        ));
                        assert!(pg
                            .list_stream_segments(&i.request.session_id)
                            .unwrap()
                            .is_empty());
                        assert_eq!(
                            pg.metadata_command_replica_state()
                                .unwrap()
                                .applied_log_index,
                            slot.id.log_index().get()
                        );
                        snapshot.finish().unwrap();
                    }
                    let failure = CompleteTerminalHandoff::test_with_after_reservation_release(
                        release_probe(&release_attempts),
                        || failure.retry(),
                    )
                    .err()
                    .unwrap();
                    assert_eq!(release_attempts.get(), 2);
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("pending-slot retirement"));
                    assert_eq!(*events.lock().unwrap(), expected_events[..9]);
                    let complete = CompleteTerminalHandoff::test_with_after_reservation_release(
                        release_probe(&release_attempts),
                        || failure.retry(),
                    )
                    .unwrap_or_else(|failure| panic!("{}", failure.error()));
                    assert_eq!(release_attempts.get(), 2);
                    assert_eq!(*events.lock().unwrap(), expected_events);
                    primary
                        .server
                        .test_require_window_primary_held(base_id.pg_id());
                    complete.release_section().unwrap();
                    primary
                        .server
                        .test_require_window_primary_released(base_id.pg_id());
                    let pg = node.get_pg(base_id.pg_id().get()).unwrap();
                    assert!(pg
                        .inspect_complete_pending_command(4, &topology())
                        .unwrap()
                        .is_none());
                    drop(pg);
                    for (window, crypto) in [
                        (&after.windows[0], &crypto),
                        (&after.windows[1], &next_crypto),
                    ] {
                        assert_eq!(
                            require_window_files_and_acks(
                                &i,
                                window,
                                &window_shards(window, &crypto.storage_bytes),
                                crypto.storage_bytes.len()
                            ),
                            crypto.storage_bytes
                        );
                    }
                    require_no_window_payload(&i, &after.windows[2]);
                    continue;
                }
                let current = i.f.handle.admit_current_route().unwrap();
                let before_eof = i.f.observe();
                let reopen_fault = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let fired = Arc::clone(&reopen_fault);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandReplicaState
                            && fired.swap(false, Ordering::SeqCst)
                        {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_ok());
                            frame.payload =
                                rpc::encode_storage_rpc_success_response(b"invalid EOF reopen");
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let reopen = parked
                    .reopen_put_eof(&current)
                    .err()
                    .expect("malformed EOF window reply must retain EOF custody");
                assert!(!reopen_fault.load(Ordering::SeqCst));
                assert_eq!(
                    i.f.observe(),
                    before_eof,
                    "failed EOF reopen must not mutate"
                );
                drop(current);
                let current = i.f.handle.admit_current_route().unwrap();
                let eof = reopen
                    .retry(&current)
                    .unwrap_or_else(|error| panic!("{}", error.error()));
                let inject = Arc::new(std::sync::atomic::AtomicBool::new(true));
                let fired = Arc::clone(&inject);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingStreamPutSnapshot
                            && fired.swap(false, Ordering::SeqCst)
                        {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_ok());
                            frame.payload =
                                rpc::encode_storage_rpc_success_response(b"invalid EOF snapshot");
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let failure = eof
                    .prepare_snapshot()
                    .err()
                    .expect("EOF snapshot reply must be decoded");
                assert!(!inject.load(Ordering::SeqCst));
                assert_eq!(i.f.observe(), before_eof);
                let prepared = failure
                    .retry()
                    .unwrap_or_else(|error| panic!("{}", error.error()));
                let snapshot = prepared.test_snapshot();
                assert_eq!(snapshot.session.session_id, i.request.session_id);
                assert_eq!(snapshot.session.next_segment_vid, after.windows[2].start);
                assert_eq!(snapshot.generation_id, after.subject.payload_generation);
                assert_eq!(snapshot.staging_segments.len(), 2);
                assert_eq!(
                    snapshot.staging_segments[0].segment_crc64,
                    crypto.storage_crc64
                );
                assert_eq!(
                    snapshot.staging_segments[1].segment_crc64,
                    next_crypto.storage_crc64
                );
                primary
                    .server
                    .test_require_window_primary_held(base_id.pg_id());
                assert_eq!(i.f.observe(), before_eof, "EOF snapshot must be read-only");

                // A lost terminal retirement confirmation must resume on the
                // same section without repeating the request decision.
                let terminal_fault = Arc::new(std::sync::atomic::AtomicBool::new(lose_ack));
                let fired = Arc::clone(&terminal_fault);
                primary
                    .server
                    .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandPendingSlotRemove
                            && fired.swap(false, Ordering::SeqCst)
                        {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_ok());
                            frame.payload = rpc::encode_storage_rpc_success_response(
                                b"invalid EOF retirement confirmation",
                            );
                            rpc::set_storage_rpc_response_connection_reusable(
                                &mut frame.payload,
                                true,
                            )
                            .unwrap();
                        }
                    }));
                let decisions = Cell::new(0);
                let request = prepared.into_request(|snapshot, subject| {
                    assert_eq!(snapshot.staging_segments.len(), 2);
                    decisions.set(decisions.get() + 1);
                    let committed = crypto.committed_encryption_evidence(subject);
                    let input = crate::StreamPutCommitInput {
                        versioning: crate::BucketVersioningState::Disabled,
                        version_id: crate::VersionId::Null,
                        owner: crate::OwnerIdentity::from_principal("stream-owner"),
                        acl_grants: Default::default(),
                        public_read: false,
                        etag_crc64: snapshot.staging_segments.iter().fold(
                            checksum::crc64::checksum(&[]),
                            |crc, segment| {
                                checksum::crc64::combine(crc, segment.payload_crc64, segment.size)
                            },
                        ),
                        tags: None,
                        metadata_blob: Default::default(),
                        system_metadata_blob: Default::default(),
                        object_lock: Default::default(),
                        encryption: committed.encryption().clone(),
                    };
                    Ok::<_, &str>((
                        input,
                        committed,
                        subject.dek_wrap_subject().aead_context().to_vec(),
                    ))
                });
                let terminal = request.advance();
                let step = if lose_ack {
                    let failure = terminal
                        .err()
                        .expect("malformed retirement must retain terminal ownership");
                    assert!(!terminal_fault.load(Ordering::SeqCst));
                    assert!(failure.request_error().is_none());
                    assert!(failure.storage_error().is_some());
                    assert_eq!(decisions.get(), 1);
                    primary
                        .server
                        .test_require_window_primary_held(base_id.pg_id());
                    failure
                        .retry()
                        .unwrap_or_else(|failure| panic!("{:?}", failure.storage_error()))
                } else {
                    terminal.unwrap_or_else(|failure| panic!("{:?}", failure.storage_error()))
                };
                assert_eq!(decisions.get(), 1);
                let completed = step
                    .into_completed()
                    .ok()
                    .expect("EOF must publish the waiting PUT");
                let outcome = if lose_ack {
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(|kind, frame| {
                            if kind == Kind::MetadataCommandPgLockRelease {
                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                    .unwrap()
                                    .is_ok());
                                frame.payload = rpc::encode_storage_rpc_success_response(
                                    b"invalid EOF section release confirmation",
                                );
                            }
                        }));
                    let Err(failure) = completed.release() else {
                        panic!("malformed section release must not erase confirmed publication");
                    };
                    assert!(
                        matches!(
                            failure.error(),
                            crate::StoreError::StorageRpc {
                                node_id: 4,
                                operation: "release complete primary section",
                                failure: rpc::StorageRpcErrorCode::PayloadDecode,
                                detail,
                            } if detail.as_str() == "nonempty release acknowledgement"
                        ),
                        "{:?}",
                        failure.error()
                    );
                    failure.into_confirmed_outcome()
                } else {
                    completed
                        .release()
                        .unwrap_or_else(|failure| panic!("{}", failure.error()))
                };
                assert_eq!(outcome.live_size, 8);
                primary
                    .server
                    .test_require_window_primary_released(base_id.pg_id());
                for member in 0..5 {
                    let node = i.f.node(NodeId::new(member));
                    let pg = node.get_pg(base_id.pg_id().get()).unwrap();
                    assert!(matches!(
                        pg.get_stream_upload(&i.request.session_id),
                        Err(crate::MetadataError::StreamSessionNotFound { .. })
                    ));
                    let crate::StoredObject::Live(object) = pg
                        .get_object_meta(&i.request.bucket, &i.request.key)
                        .unwrap()
                    else {
                        panic!("EOF must publish an object on every member")
                    };
                    assert_eq!(object.size, outcome.live_size);
                    assert_eq!(object.generation_id, after.subject.payload_generation);
                    assert_eq!(object.encryption, outcome.encryption);
                }
                for (window, fixture, plaintext) in [
                    (&after.windows[0], &crypto, b"data"),
                    (&after.windows[1], &next_crypto, b"next"),
                ] {
                    let mut ciphertext = Vec::new();
                    for (index, node) in window
                        .participants
                        .files
                        .iter()
                        .take(usize::from(window.geometry.ec.k))
                        .enumerate()
                    {
                        let key = crate::ShardKey::new(
                            &window.segment_hash,
                            window.start.get(),
                            index as u8,
                        );
                        ciphertext.extend_from_slice(
                            &i.f.node(*node)
                                .read_shard_file(window.participants.data_pg.get(), &key)
                                .unwrap(),
                        );
                    }
                    ciphertext.truncate(fixture.storage_bytes.len());
                    assert_eq!(
                        fixture.open_committed_payload(
                            &outcome.encryption,
                            &outcome.value,
                            &ciphertext
                        ),
                        plaintext
                    );
                }
            }
        }
    }
}

#[test]
fn staging_stream_introduction_files_unix_tls_through_append_and_successor() {
    stream_introduction_files_unix_tls_cases(&[
        "publish",
        "allocation reply",
        "release",
        "park reply",
        "buffered",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_reopen() {
    stream_introduction_files_unix_tls_cases(&["resume", "advanced resume", "same-object resume"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_eof() {
    stream_introduction_files_unix_tls_cases(&["part EOF"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_eof_reopen_to_abort() {
    stream_introduction_files_unix_tls_cases(&["part EOF abort"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_eof_snapshot_to_abort() {
    stream_introduction_files_unix_tls_cases(&["part EOF snapshot abort"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_abort_install() {
    stream_introduction_files_unix_tls_cases(&["part abort"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_abort_finish() {
    stream_introduction_files_unix_tls_cases(&["part abort finish"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_abort_retry_policy() {
    stream_introduction_files_unix_tls_cases(&[
        "part abort retry",
        "part abort retry apply",
        "part abort integrity",
        "part abort exhausted",
        "part abort cutoff",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_abort_drive() {
    stream_introduction_files_unix_tls_cases(&[
        "part abort drive",
        "part abort drive exhausted",
        "part abort drive integrity",
        "part abort drive expired",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_abort_request() {
    stream_introduction_files_unix_tls_cases(&[
        "part abort request",
        "part abort request integrity",
        "part abort request finish",
        "part abort request release",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_reserved_eof() {
    stream_introduction_files_unix_tls_cases(&[
        "part reserved EOF",
        "part EOF crossed body",
        "part EOF request declined",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_finish() {
    stream_introduction_files_unix_tls_cases(&["part EOF finish"]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_finish_retry_stops() {
    stream_introduction_files_unix_tls_cases(&[
        "part EOF retry capacity",
        "part EOF retry cutoff",
        "part EOF retry exhausted",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_request_driver() {
    stream_introduction_files_unix_tls_cases(&[
        "part EOF driver confirmed",
        "part EOF driver declined",
        "part EOF driver recovery",
        "part EOF driver absent slot",
        "part EOF driver crossed part",
        "part EOF driver crossed admission",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_uncertainty_survives_unsent_retry() {
    stream_introduction_files_unix_tls_cases(&[
        "part EOF driver uncertain then unsent",
        "part EOF driver uncertain then unsent absent slot",
    ]);
}

#[test]
fn staging_stream_introduction_files_unix_tls_parked_part_reserved_reopen_to_abort() {
    stream_introduction_files_unix_tls_cases(&[
        "part EOF reserved reopen abort",
        "part EOF reserved reopen release failure",
        "part EOF reserved reopen lost release",
        "part EOF reserved snapshot lost release",
        "part EOF reserved snapshot lost both releases",
        "part EOF reserved decision lost release",
        "part EOF reserved preparation lost release",
        "part EOF reserved unsent install lost release",
    ]);
}

fn stream_introduction_files_unix_tls_cases(faults: &[&'static str]) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for (tls, fault) in [false, true]
            .into_iter()
            .flat_map(|tls| faults.iter().copied().map(move |fault| (tls, fault)))
        {
            let drive_part = fault.starts_with("part EOF driver ");
            let part_abort = fault.starts_with("part abort");
            let installs_part_abort =
                part_abort && matches!(target, StagingTarget::UploadPart { .. });
            let abort_after_eof_reopen = fault == "part EOF abort";
            let abort_after_eof_snapshot = fault == "part EOF snapshot abort";
            let reserved_reopen_abort = fault == "part EOF reserved reopen abort";
            let reserved_reopen_release_failure =
                fault == "part EOF reserved reopen release failure";
            let snapshot_release_unconfirmed =
                fault == "part EOF reserved snapshot lost both releases";
            let declined_with_lost_release = fault == "part EOF reserved decision lost release";
            let preparation_with_lost_release =
                fault == "part EOF reserved preparation lost release";
            let unsent_with_lost_release = fault == "part EOF reserved unsent install lost release";
            let reserved_snapshot_lost_release = fault == "part EOF reserved snapshot lost release"
                || snapshot_release_unconfirmed
                || declined_with_lost_release
                || preparation_with_lost_release
                || unsent_with_lost_release;
            let reserved_reopen_lost_release =
                fault == "part EOF reserved reopen lost release" || reserved_snapshot_lost_release;
            let reserved_reopen_cleanup = reserved_reopen_abort
                || reserved_reopen_release_failure
                || reserved_reopen_lost_release;
            let abort_after_eof = abort_after_eof_reopen
                || abort_after_eof_snapshot
                || (reserved_reopen_cleanup && !snapshot_release_unconfirmed);
            if abort_after_eof && matches!(target, StagingTarget::StreamPut) {
                continue;
            }
            if part_abort
                && !installs_part_abort
                && fault != "part abort"
                && fault != "part abort finish"
                && fault != "part abort request"
            {
                continue;
            }
            let finish_part = matches!(fault, "part EOF finish" | "part EOF driver confirmed");
            let uncertain_then_unsent = fault.starts_with("part EOF driver uncertain then unsent");
            let absent_slot = matches!(
                fault,
                "part EOF driver absent slot" | "part EOF driver uncertain then unsent absent slot"
            );
            let stop_part = fault.starts_with("part EOF retry ")
                || fault == "part EOF driver recovery"
                || uncertain_then_unsent
                || absent_slot;
            let reserved_part_eof = finish_part
                || stop_part
                || drive_part
                || reserved_reopen_cleanup
                || matches!(
                    fault,
                    "part reserved EOF" | "part EOF crossed body" | "part EOF request declined"
                );
            if reserved_part_eof && matches!(target, StagingTarget::StreamPut) {
                continue;
            }
            let reject_release = fault == "release";
            let mut embedded_file = None;
            let mut parked_after_admission = None;
            let (after, _, expected) = introduction_prepared!(
                if finish_part {
                    encrypted_with_upload_checksum(
                        target.clone(),
                        std::array::from_fn::<_, 5, _>(|n| (n as u32, tls)),
                        Some(
                            checksum::MultipartChecksumConfig::new(
                                checksum::ChecksumAlgorithm::Crc64nvme,
                                None,
                            )
                            .unwrap(),
                        ),
                    )
                } else {
                    encrypted_fixture(target.clone(), tls)
                },
                |i, primary, route, session, introduced, replicas, before, held, proof| {
                    let id = introduced.id();
                    let window = introduced
                        .finish_remote(&replicas)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let first = owner(&i);
                    let participants = &first.windows[0].participants;
                    embedded_file = participants.files.iter().copied().skip(1).find(|&node| {
                        node != primary.node && node != participants.acknowledgement_primary
                    });
                    let mut crypto = crate::tests::sse_s3_segment_test_fixture(b"data", 0);
                    let prepared = window
                        .prepare_and_allocate_first_segment(4, |context| {
                            assert_eq!(*context.encryption(), i.request.encryption);
                            assert!(context.matches_encryption_and_length(&crypto.encryption, 4));
                            assert!(!context.matches_encryption_and_length(&crypto.encryption, 3));
                            assert_eq!(context.segment_index(), 0);
                            match &first.subject.target {
                                StagingTarget::StreamPut => crypto
                                    .encrypt_standard_segment_for_subject(
                                        context.subject(),
                                        0,
                                        b"data",
                                    ),
                                StagingTarget::UploadPart {
                                    upload_id,
                                    part_number,
                                    ..
                                } => crypto.encrypt_multipart_segment_for_subject(
                                    context.subject(),
                                    upload_id,
                                    *part_number,
                                    first.subject.payload_generation,
                                    0,
                                    b"data",
                                ),
                                StagingTarget::DirectPut => unreachable!(),
                            }
                            Ok::<_, &str>((crypto.storage_bytes.clone(), crypto.payload_crc64))
                        })
                        .unwrap_or_else(|failure| {
                            let (custody, error) = failure.into_parts();
                            panic!("{}; callback: {error:?}", custody.error());
                        });
                    assert_eq!(crypto.storage_bytes, ciphertext(&i, &first).storage_bytes);
                    assert_eq!(prepared.test_segment().segment_crc64, crypto.storage_crc64);
                    assert_eq!(prepared.test_segment().payload_crc64, crypto.payload_crc64);
                    let shards = shards(&first, &crypto.storage_bytes);
                    let dispatch = prepared
                        .into_file_dispatch()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    primary
                        .server
                        .test_require_window_primary_released(id.pg_id());
                    assert!(session
                        .borrow_complete_primary(
                            &primary.client,
                            id.pg_id(),
                            id.cluster_epoch(),
                            deadline()
                        )
                        .is_err());
                    let file_calls = Arc::new(AtomicUsize::new(0));
                    let ack_calls = Arc::new(AtomicUsize::new(0));
                    for peer in &i.f.remote {
                        let files = Arc::clone(&file_calls);
                        let acks = Arc::clone(&ack_calls);
                        peer.server.set_response_frame_test_hook(Arc::new(move |kind, _| {
                            if kind == Kind::StagingShardWrite {
                                files.fetch_add(1, Ordering::SeqCst);
                            } else if kind == Kind::StagingShardAckRecord
                                && acks.fetch_add(1, Ordering::SeqCst) == 0
                            {
                                crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                            }
                        }));
                    }
                    let failure = dispatch
                        .stage()
                        .err()
                        .expect("lost acknowledgement response");
                    assert_eq!(file_calls.load(Ordering::SeqCst), shards.len());
                    assert_eq!(ack_calls.load(Ordering::SeqCst), 1);
                    let ready = failure
                        .into_writer()
                        .stage()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(
                        file_calls.load(Ordering::SeqCst),
                        shards.len(),
                        "confirmed files must not be resent"
                    );
                    assert_eq!(ack_calls.load(Ordering::SeqCst), 2);
                    require_payload(&i, &first, &crypto, &shards);
                    let physical_history = ready.test_binding_state();
                    let lost_prepare = Arc::new(AtomicUsize::new(0));
                    let prepare_replies = Arc::clone(&lost_prepare);
                    primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::StagingStreamAppendPrepare {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap()
                                .is_ok());
                            prepare_replies.fetch_add(1, Ordering::SeqCst);
                            crate::node_runtime::server::StorageNodeServer::test_lose_stream_append_reply();
                        }
                    }));
                    let before_prepare = i.f.observe();
                    let failure = ready
                        .prepare_owned_remote_append()
                        .err()
                        .expect("lost append preparation reply");
                    assert_eq!(lost_prepare.load(Ordering::SeqCst), 1);
                    let ready = failure.into_acknowledged();
                    assert_eq!(ready.test_binding_state(), physical_history);
                    assert_eq!(i.f.observe(), before_prepare);
                    require_payload(&i, &first, &crypto, &shards);
                    primary
                        .server
                        .set_response_frame_test_hook(Arc::new(|_, _| {}));
                    let submission = ready
                        .prepare_owned_remote_append()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let failure = submission
                        .into_publication()
                        .err()
                        .expect("must install before publication");
                    assert!(failure
                        .error()
                        .to_string()
                        .contains("confirmed installation"));
                    let mut submission = failure.into_submission();
                    submission.install().unwrap();
                    let mut publication = submission
                        .into_publication()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    publication.publish().unwrap();
                    let applied = Arc::new(std::sync::Mutex::new(Vec::new()));
                    let retire_calls = Arc::new(AtomicUsize::new(0));
                    let inspect_calls = Arc::new(AtomicUsize::new(0));
                    for peer in &i.f.remote {
                        let node = peer.node.as_u32();
                        let applied = Arc::clone(&applied);
                        let retire_calls = Arc::clone(&retire_calls);
                        let inspect_calls = Arc::clone(&inspect_calls);
                        peer.server
                            .set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                if node == 4
                                    && kind == Kind::MetadataCommandReplicaState
                                    && inspect_calls.fetch_add(1, Ordering::SeqCst) == 0
                                {
                                    frame.payload = rpc::encode_storage_rpc_success_response(&[]);
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                    return;
                                }
                                let fault = match kind {
                                    Kind::MetadataCommandApplyAndRecord => {
                                        let mut order = applied.lock().unwrap();
                                        let first = !order.contains(&node);
                                        order.push(node);
                                        node == 2 && first
                                    }
                                    Kind::MetadataCommandPendingSlotRemove => {
                                        retire_calls.fetch_add(1, Ordering::SeqCst) == 0
                                    }
                                    _ => false,
                                };
                                if fault {
                                    assert!(rpc::decode_storage_rpc_response_payload(
                                        &frame.payload
                                    )
                                    .unwrap()
                                    .is_ok());
                                    frame.payload = rpc::encode_storage_rpc_error_response(
                                        &rpc::StorageRpcErrorResponse {
                                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                            message: "append confirmation not received".into(),
                                        },
                                    )
                                    .unwrap();
                                    rpc::set_storage_rpc_response_connection_reusable(
                                        &mut frame.payload,
                                        true,
                                    )
                                    .unwrap();
                                }
                            }));
                    }
                    assert!(publication.apply_remaining().is_err());
                    assert_eq!(*applied.lock().unwrap(), [0, 4, 1, 2]);
                    let blocked = publication
                        .into_terminal()
                        .err()
                        .expect("unconfirmed apply blocks retirement");
                    assert_eq!(retire_calls.load(Ordering::SeqCst), 0);
                    let mut publication = blocked.into_owner();
                    publication.apply_remaining().unwrap();
                    assert_eq!(*applied.lock().unwrap(), [0, 4, 1, 2, 2, 3]);
                    let mut terminal = publication
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert!(terminal.retire().is_err());
                    let blocked = terminal
                        .into_successor()
                        .err()
                        .expect("unconfirmed retirement blocks successor");
                    assert_eq!(retire_calls.load(Ordering::SeqCst), 1);
                    let mut terminal = blocked.into_owner();
                    terminal.retire().unwrap();
                    assert_eq!(retire_calls.load(Ordering::SeqCst), 2);
                    let before_inspection = i.f.observe();
                    let blocked = terminal
                        .into_successor()
                        .err()
                        .expect("malformed successor inspection");
                    assert_eq!(inspect_calls.load(Ordering::SeqCst), 1);
                    assert_eq!(i.f.observe(), before_inspection);
                    let next = blocked
                        .into_owner()
                        .into_successor()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    assert_eq!(inspect_calls.load(Ordering::SeqCst), 2);
                    assert_eq!(retire_calls.load(Ordering::SeqCst), 2);
                    assert_eq!(
                        next.observation().prefix.applied_log_index,
                        id.log_index().get() + 1
                    );
                    let advanced = owner(&i);
                    assert_eq!(advanced.windows.len(), 2);
                    assert_eq!(advanced.references.len(), 1);
                    let first_segment = with_pg(&i, |pg| {
                        pg.list_stream_segments(&i.request.session_id)
                            .unwrap()
                            .remove(0)
                    });
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                        assert_eq!(segments.len(), 1);
                        assert_eq!(segments[0], first_segment);
                        assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                        assert_eq!(segments[0].payload_crc64, crypto.payload_crc64);
                        assert_eq!(segments[0].segment_vid, first.windows[0].start);
                    }
                    require_payload(&i, &first, &crypto, &shards);
                    let proofs = reservations(&i);
                    let mut second = crate::tests::sse_s3_segment_test_fixture(b"next", 1);
                    let lose_reply = fault == "allocation reply";
                    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                    let observed = Arc::clone(&calls);
                    primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        observed.lock().unwrap().push(kind);
                        if kind == Kind::ObjectStreamSegmentAppendPrepare && lose_reply {
                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload)
                                .unwrap().is_ok());
                            crate::node_runtime::server::StorageNodeServer::test_lose_stream_allocation_reply();
                        }
                    }));
                    let allocation = next.prepare_and_allocate(4, |context| {
                        assert_eq!(context.encryption(), &crypto.encryption);
                        assert_eq!(context.segment_index(), 1);
                        assert!(context.matches_encryption_and_length(&second.encryption, 4));
                        match &advanced.subject.target {
                            StagingTarget::StreamPut => second
                                .encrypt_standard_segment_for_subject(
                                    context.subject(),
                                    1,
                                    b"next",
                                ),
                            StagingTarget::UploadPart {
                                upload_id,
                                part_number,
                                ..
                            } => second.encrypt_multipart_segment_for_subject(
                                context.subject(),
                                upload_id,
                                *part_number,
                                advanced.subject.payload_generation,
                                1,
                                b"next",
                            ),
                            StagingTarget::DirectPut => unreachable!(),
                        }
                        Ok::<_, std::convert::Infallible>((
                            second.storage_bytes.clone(),
                            second.payload_crc64,
                        ))
                    });
                    assert_ne!(second.storage_bytes, crypto.storage_bytes);
                    assert_eq!(
                        *calls.lock().unwrap(),
                        [Kind::ObjectStreamSegmentAppendPrepare],
                        "allocate once on the existing section, without acquiring a replacement"
                    );
                    let mut published_second = None;
                    let mut resumed_cursor = None;
                    let mut buffered_third = false;
                    if lose_reply {
                        let failed = allocation.err().expect("lost successor allocation reply");
                        let (append_id, stored) = failed.test_custody();
                        assert_eq!(append_id.log_index().get(), id.log_index().get() + 1);
                        assert_eq!(stored, Some(second.storage_bytes.as_slice()));
                        let after_allocation = i.f.observe();
                        drop(failed);
                        assert_eq!(
                            *calls.lock().unwrap(),
                            [Kind::ObjectStreamSegmentAppendPrepare]
                        );
                        require_no_window_payload(&i, &advanced.windows[1]);
                        assert_eq!(i.f.observe(), after_allocation);
                    } else {
                        let allocated = allocation.unwrap_or_else(|e| panic!("{:?}", e.error()));
                        let (segment, stored) = allocated.test_payload();
                        assert_eq!(stored, second.storage_bytes);
                        assert_eq!(segment.segment_index, 1);
                        assert_eq!(segment.segment_vid, advanced.windows[1].start);
                        assert_eq!(segment.segment_crc64, second.storage_crc64);
                        assert_eq!(segment.payload_crc64, second.payload_crc64);
                        let mut expected_second = segment.clone();
                        let window = &advanced.windows[1];
                        let observed = observe_successor_staging(&i, reject_release);
                        let before_binding = i.f.observe();
                        let bound = allocated.into_file_dispatch();
                        assert_eq!(observed.releases.load(Ordering::SeqCst), 1);
                        assert_eq!(observed.files.load(Ordering::SeqCst), 0);
                        assert_eq!(observed.acknowledgements.load(Ordering::SeqCst), 0);
                        require_no_window_payload(&i, window);
                        assert_eq!(i.f.observe(), before_binding);
                        if reject_release {
                            let failed = bound.err().expect("unconfirmed release grants no writer");
                            let (append_id, ciphertext) = failed.test_custody();
                            assert_eq!(append_id.log_index().get(), id.log_index().get() + 1);
                            assert_eq!(ciphertext, second.storage_bytes);
                            drop(failed);
                            require_no_window_payload(&i, window);
                            assert_eq!(i.f.observe(), before_binding);
                        } else {
                            primary
                                .server
                                .test_require_window_primary_released(id.pg_id());
                            let dispatch = bound.unwrap_or_else(|e| panic!("{}", e.error()));
                            let expected_shards = window_shards(window, &second.storage_bytes);
                            let failed = dispatch
                                .stage()
                                .err()
                                .expect("lost successor acknowledgement");
                            assert_eq!(
                                observed.files.load(Ordering::SeqCst),
                                expected_shards.len()
                            );
                            assert_eq!(observed.acknowledgements.load(Ordering::SeqCst), 1);
                            let acknowledged = failed
                                .into_writer()
                                .stage()
                                .unwrap_or_else(|e| panic!("{}", e.error()));
                            assert_eq!(
                                observed.files.load(Ordering::SeqCst),
                                expected_shards.len(),
                                "confirmed successor files were resent"
                            );
                            assert_eq!(observed.acknowledgements.load(Ordering::SeqCst), 2);
                            require_window_payload(&i, window, &second, &expected_shards, b"next");
                            assert_eq!(
                                owner(&i),
                                advanced,
                                "staging must not publish the successor"
                            );
                            with_pg(&i, |pg| {
                                assert_eq!(
                                    pg.list_stream_segments(&i.request.session_id)
                                        .unwrap()
                                        .as_slice(),
                                    std::slice::from_ref(&first_segment)
                                );
                            });
                            let keys: Vec<_> = (0..expected_shards.len())
                                .map(|index| {
                                    crate::ShardKey::new(
                                        &window.segment_hash,
                                        window.start.get(),
                                        index as u8,
                                    )
                                })
                                .collect();
                            let acks: Vec<_> = keys
                                .iter()
                                .zip(&expected_shards)
                                .map(|(key, bytes)| {
                                    (
                                        key,
                                        crate::WriteAck {
                                            stored_size: bytes.len() as u64,
                                            crc64: checksum::crc64::checksum(bytes),
                                        },
                                    )
                                })
                                .collect();
                            expected_second.shard_integrity = Some(
                                crate::types::SegmentShardIntegrityWitness::from_ordered_shard_acks(
                                    expected_second.data_pg_id, window.geometry.ec, &window.segment_hash,
                                    window.start, second.storage_bytes.len() as u64, second.storage_crc64, &acks,
                                ).unwrap().durable_record(),
                            );
                            let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
                            for peer in &i.f.remote {
                                let attempts = Arc::clone(&attempts);
                                let node = peer.node.as_u32();
                                peer.server.set_response_frame_test_hook(Arc::new(
                                    move |kind, frame| {
                                        use Kind::*;
                                        let fault = matches!((node, kind),
                                            (4, StagingStreamAppendPrepare
                                                | StagingStreamAppendInstall
                                                | MetadataCommandPublicationStart
                                                | MetadataCommandPendingSlotRemove
                                                | MetadataCommandReplicaState)
                                            | (2, MetadataCommandApplyAndRecord));
                                        if fault || matches!(kind, MetadataCommandPgLockAcquire
                                            | StagingStreamAppendPrepare | MetadataCommandApplyAndRecord)
                                        {
                                            let mut calls = attempts.lock().unwrap();
                                            let inject = fault && !calls.contains(&(node, kind));
                                            calls.push((node, kind));
                                            if inject {
                                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                                frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                                    code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                                    message: "second append confirmation fault".into(),
                                                }).unwrap();
                                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                            }
                                        }
                                    },
                                ));
                            }
                            use Kind::*;
                            let expected_attempts = [
                                (4, MetadataCommandPgLockAcquire),
                                (4, StagingStreamAppendPrepare),
                                (4, MetadataCommandPgLockAcquire),
                                (4, StagingStreamAppendPrepare),
                                (4, StagingStreamAppendInstall),
                                (4, StagingStreamAppendInstall),
                                (4, MetadataCommandPublicationStart),
                                (4, MetadataCommandPublicationStart),
                                (0, MetadataCommandApplyAndRecord),
                                (4, MetadataCommandApplyAndRecord),
                                (1, MetadataCommandApplyAndRecord),
                                (2, MetadataCommandApplyAndRecord),
                                (2, MetadataCommandApplyAndRecord),
                                (3, MetadataCommandApplyAndRecord),
                                (4, MetadataCommandPendingSlotRemove),
                                (4, MetadataCommandPendingSlotRemove),
                                (4, MetadataCommandReplicaState),
                                (4, MetadataCommandReplicaState),
                            ];
                            let mut result = acknowledged.finish_owned_remote_append();
                            for (phase, attempts_completed) in [
                                ("Preparation", 2),
                                ("Installation", 5),
                                ("Publication", 7),
                                ("Application", 12),
                                ("Retirement", 15),
                                ("Successor", 17),
                            ] {
                                let failure = result
                                    .err()
                                    .unwrap_or_else(|| panic!("missing {phase} fault"));
                                assert!(
                                    format!("{:?}", failure.error()).starts_with(phase),
                                    "{phase}: {:?}",
                                    failure.error()
                                );
                                assert_eq!(
                                    *attempts.lock().unwrap(),
                                    expected_attempts[..attempts_completed]
                                );
                                result = failure.resume();
                            }
                            let successor =
                                result.unwrap_or_else(|failure| panic!("{:?}", failure.error()));
                            assert_eq!(*attempts.lock().unwrap(), expected_attempts);
                            assert_eq!(
                                successor.observation().prefix.applied_log_index,
                                id.log_index().get() + 2
                            );
                            let final_state = i.f.observe();
                            let releases = Arc::new(AtomicUsize::new(0));
                            let replies = Arc::clone(&releases);
                            primary.server.set_response_frame_test_hook(Arc::new(
                                move |kind, frame| {
                                    if kind == Kind::MetadataCommandPgLockRelease {
                                        replies.fetch_add(1, Ordering::SeqCst);
                                        assert!(rpc::decode_storage_rpc_response_payload(
                                            &frame.payload
                                        )
                                        .unwrap()
                                        .is_ok());
                                        if fault == "park reply" {
                                            frame.payload =
                                                rpc::encode_storage_rpc_success_response(
                                                    b"malformed park release",
                                                );
                                        }
                                    }
                                },
                            ));
                            let parked =
                                wait_for_primary_release(primary, id.pg_id(), || successor.park());
                            assert_eq!(releases.load(Ordering::SeqCst), 1);
                            if fault == "park reply" {
                                let failure = parked
                                    .err()
                                    .expect("malformed release must not authorize a body wait");
                                assert_eq!(
                                    failure.id().log_index().get(),
                                    id.log_index().get() + 2
                                );
                                let crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                    crate::StoreError::StorageRpc {
                                        operation: "release complete primary section",
                                        detail,
                                        ..
                                    },
                                ) = failure.error() else {
                                    panic!("unexpected park failure: {:?}", failure.error());
                                };
                                assert_eq!(detail.as_str(), "nonempty release acknowledgement");
                                drop(failure);
                            } else {
                                let parked = parked.unwrap_or_else(|e| panic!("{}", e.error()));
                                assert_eq!(
                                    parked.observation().prefix.applied_log_index,
                                    id.log_index().get() + 2
                                );
                                // The parked owner is still live while another caller
                                // acquires and releases the same object-PG section.
                                let other = primary
                                    .client
                                    .open_complete_fanout_primary(&route, deadline())
                                    .unwrap();
                                other
                                    .borrow_complete_primary(
                                        &primary.client,
                                        id.pg_id(),
                                        id.cluster_epoch(),
                                        deadline(),
                                    )
                                    .unwrap()
                                    .release_until()
                                    .unwrap();
                                assert_eq!(releases.load(Ordering::SeqCst), 2);
                                if fault.starts_with("part abort request") {
                                    use Kind::{
                                        MetadataCommandApplyAndRecord as Apply,
                                        MetadataCommandPendingSlotRemove as Retire,
                                        MetadataCommandPgLockAcquire as Acquire,
                                        MetadataCommandPgLockRelease as Release,
                                        MetadataCommandPublicationStart as Publish,
                                        StagingParkedPartAbortInstall as Install,
                                        StagingStreamIntroductionContender as Inspect,
                                    };
                                    let staged = owner(&i);
                                    let events = part_abort_finish_faults(&i, fault);
                                    let admission = i.f.handle.admit_current_route().unwrap();
                                    let result = parked.abort_upload_part(&admission);
                                    if !installs_part_abort {
                                        let failure = result
                                            .err()
                                            .expect("crossed PUT cannot abort as a part");
                                        assert!(failure.drive_failure().is_none());
                                        assert!(failure
                                            .preparation_error()
                                            .unwrap()
                                            .to_string()
                                            .contains("requires an UploadPart stream"));
                                        assert_eq!(i.f.observe(), final_state);
                                        assert!(events.lock().unwrap().is_empty());
                                    } else if fault == "part abort request integrity" {
                                        let failure = result.err().expect(
                                            "unconfirmed installation cannot report success",
                                        );
                                        assert!(failure.preparation_error().is_none());
                                        let stopped = failure
                                            .drive_failure()
                                            .unwrap()
                                            .installation_failure()
                                            .unwrap();
                                        assert!(stopped.may_have_installed());
                                        assert_eq!(
                                            *events.lock().unwrap(),
                                            [(4, Acquire), (4, Install)]
                                        );
                                        with_pg(&i, |pg| {
                                            let slot = pg
                                                .inspect_complete_pending_command(4, &topology())
                                                .unwrap()
                                                .unwrap();
                                            assert_eq!(
                                                slot.id.log_index().get(),
                                                id.log_index().get() + 3
                                            );
                                            assert!(!slot.publication_started);
                                        });
                                        assert_eq!(owner(&i), staged);
                                        drop(failure);
                                        assert_eq!(
                                            *events.lock().unwrap(),
                                            [(4, Acquire), (4, Install)]
                                        );
                                    } else if fault == "part abort request finish" {
                                        let failure = result.err().expect(
                                            "partially applied abort cannot report success",
                                        );
                                        let drive = failure.drive_failure().unwrap();
                                        assert!(drive.installation_failure().is_none());
                                        let stopped = drive.finish_failure().unwrap();
                                        assert!(stopped
                                            .error()
                                            .to_string()
                                            .contains("replica application"));
                                        assert_eq!(
                                            stopped.id().log_index().get(),
                                            id.log_index().get() + 3
                                        );
                                        assert_eq!(owner(&i), close::expected_closed(&staged));
                                        let trailing = i.f.node(NodeId::new(3));
                                        let pg = trailing.get_pg(id.pg_id().get()).unwrap();
                                        let snapshot = pg.command_build_snapshot().unwrap();
                                        assert_eq!(append::load(&pg, &staged), staged);
                                        snapshot.finish().unwrap();
                                        let expected = [
                                            (4, Acquire),
                                            (4, Install),
                                            (4, Inspect),
                                            (4, Publish),
                                            (0, Apply),
                                            (4, Apply),
                                            (1, Apply),
                                            (2, Apply),
                                        ];
                                        assert_eq!(*events.lock().unwrap(), expected);
                                        drop(failure);
                                        assert_eq!(*events.lock().unwrap(), expected);
                                    } else {
                                        let confirmed = result
                                            .ok()
                                            .expect("confirmed abort survives release failure");
                                        assert_eq!(
                                            confirmed.id.log_index().get(),
                                            id.log_index().get() + 3
                                        );
                                        if fault == "part abort request release" {
                                            assert!(matches!(
                                                confirmed.section_release_error,
                                                Some(crate::StoreError::StorageRpc {
                                                    node_id: 4,
                                                    operation: "release complete primary section",
                                                    failure: rpc::StorageRpcErrorCode::PayloadDecode,
                                                    detail,
                                                }) if detail.as_str() == "nonempty release acknowledgement"
                                            ));
                                        } else {
                                            assert!(confirmed.section_release_error.is_none());
                                        }
                                        let mut expected = vec![(4, Acquire), (4, Install)];
                                        if fault == "part abort request" {
                                            expected.push((4, Install));
                                        }
                                        expected.extend([
                                            (4, Inspect),
                                            (4, Publish),
                                            (0, Apply),
                                            (4, Apply),
                                            (1, Apply),
                                            (2, Apply),
                                            (3, Apply),
                                            (4, Retire),
                                            (4, Release),
                                        ]);
                                        assert_eq!(*events.lock().unwrap(), expected);
                                        primary
                                            .server
                                            .test_require_window_primary_released(id.pg_id());
                                        require_parked_part_aborted(&i, confirmed.id, &staged);
                                        require_no_window_payload(&i, &staged.windows[2]);
                                    }
                                } else if part_abort {
                                    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                                    let replies = Arc::clone(&calls);
                                    primary.server.set_response_frame_test_hook(Arc::new(
                                        move |kind, frame| {
                                            use Kind::*;
                                            if !matches!(
                                                kind,
                                                MetadataCommandPgLockAcquire
                                                    | StagingParkedPartAbortInstall
                                                    | StagingStreamIntroductionContender
                                                    | StagingStreamPartInstall
                                                    | MetadataCommandPublicationStart
                                                    | MetadataCommandApplyAndRecord
                                            ) {
                                                return;
                                            }
                                            let mut calls = replies.lock().unwrap();
                                            let attempt =
                                                calls.iter().filter(|&&seen| seen == kind).count();
                                            calls.push(kind);
                                            if kind != StagingParkedPartAbortInstall || attempt >= 2
                                            {
                                                return;
                                            }
                                            let reply = rpc::decode_storage_rpc_response_payload(
                                                &frame.payload,
                                            )
                                            .unwrap()
                                            .unwrap();
                                            frame.payload = if attempt == 0 {
                                                rpc::encode_storage_rpc_success_response(
                                                    b"lost UploadPart abort reply",
                                                )
                                            } else {
                                                let (binding, command) = reply.split_at(38);
                                                let original =
                                                    rpc::complete_applied::decode(command).unwrap();
                                                let changed = ContextualCommand::decode_command(
                                                    original.command,
                                                    original.checksum,
                                                    &topology(),
                                                )
                                                .unwrap()
                                                .test_cross_parked_abort_manifest(tls);
                                                let changed = changed.encode_command().unwrap();
                                                assert_ne!(
                                                    changed.checksum_crc64(),
                                                    original.checksum
                                                );
                                                let body = rpc::complete_applied::encode(
                                                    rpc::complete_applied::BorrowedRequest {
                                                        command: changed.bytes(),
                                                        checksum: changed.checksum_crc64(),
                                                        ..original
                                                    },
                                                )
                                                .unwrap();
                                                rpc::encode_storage_rpc_success_response(
                                                    &[binding, &body].concat(),
                                                )
                                            };
                                            rpc::set_storage_rpc_response_connection_reusable(
                                                &mut frame.payload,
                                                true,
                                            )
                                            .unwrap();
                                        },
                                    ));
                                    let admission = i.f.handle.admit_current_route().unwrap();
                                    let result = parked.reopen_part_abort(&admission);
                                    if installs_part_abort {
                                        let staged = owner(&i);
                                        let bound = result
                                            .unwrap_or_else(|e| panic!("{}", e.error()))
                                            .bind_installation()
                                            .unwrap_or_else(|e| panic!("{}", e.error()));
                                        assert_eq!(i.f.observe(), final_state);
                                        assert_eq!(
                                            *calls.lock().unwrap(),
                                            [Kind::MetadataCommandPgLockAcquire]
                                        );
                                        if fault.starts_with("part abort drive") {
                                            use Kind::{
                                                MetadataCommandApplyAndRecord as Apply,
                                                MetadataCommandPendingSlotRemove as Retire,
                                                MetadataCommandPgLockRelease as Release,
                                                MetadataCommandPublicationStart as Publish,
                                                StagingParkedPartAbortInstall as Install,
                                                StagingStreamIntroductionContender as Inspect,
                                            };
                                            let events = part_abort_finish_faults(&i, fault);
                                            let mut waits = Vec::new();
                                            let mut expired = None;
                                            let result = if fault == "part abort drive" {
                                                bound.drive()
                                            } else {
                                                bound.drive_with_wait(|delay| {
                                                    waits.push(delay.as_millis());
                                                    if fault == "part abort drive expired" {
                                                        expired = Some(
                                                            crate::clock::test_time_override_guard(
                                                                u64::MAX,
                                                            ),
                                                        );
                                                    }
                                                })
                                            };
                                            drop(expired);
                                            let expected: &[_] = match fault {
                                                "part abort drive" => {
                                                    let complete = result
                                                        .ok()
                                                        .expect("exact abort must converge");
                                                    complete.release_section().unwrap();
                                                    primary
                                                        .server
                                                        .test_require_window_primary_released(
                                                            id.pg_id(),
                                                        );
                                                    &[
                                                        (4, Install),
                                                        (4, Install),
                                                        (4, Inspect),
                                                        (4, Publish),
                                                        (0, Apply),
                                                        (4, Apply),
                                                        (1, Apply),
                                                        (2, Apply),
                                                        (3, Apply),
                                                        (4, Retire),
                                                        (4, Retire),
                                                        (4, Release),
                                                    ]
                                                }
                                                "part abort drive exhausted" => {
                                                    let failure = result.err().expect(
                                                        "installation and finish share the budget",
                                                    );
                                                    let stopped = failure
                                                        .finish_failure()
                                                        .expect("stop during finish");
                                                    assert!(stopped
                                                        .stop()
                                                        .to_string()
                                                        .contains("budget exhausted"));
                                                    assert!(stopped
                                                        .error()
                                                        .to_string()
                                                        .contains("pending-slot retirement"));
                                                    assert_eq!(waits, [2, 4]);
                                                    require_parked_part_aborted(
                                                        &i,
                                                        stopped.id(),
                                                        &staged,
                                                    );
                                                    &[
                                                        (4, Install),
                                                        (4, Install),
                                                        (4, Install),
                                                        (4, Inspect),
                                                        (4, Publish),
                                                        (0, Apply),
                                                        (4, Apply),
                                                        (1, Apply),
                                                        (2, Apply),
                                                        (3, Apply),
                                                        (4, Retire),
                                                    ]
                                                }
                                                "part abort drive integrity"
                                                | "part abort drive expired" => {
                                                    let failure = result.err().expect(
                                                        "unconfirmed installation cannot finish",
                                                    );
                                                    let stopped = failure
                                                        .installation_failure()
                                                        .expect("stop during installation");
                                                    assert!(
                                                        stopped.may_have_installed(),
                                                        "{}",
                                                        stopped.error()
                                                    );
                                                    if fault == "part abort drive integrity" {
                                                        assert!(stopped
                                                            .stop()
                                                            .to_string()
                                                            .contains(
                                                                "does not permit exact retry"
                                                            ));
                                                        assert!(waits.is_empty());
                                                    } else {
                                                        assert!(stopped
                                                            .stop()
                                                            .to_string()
                                                            .contains(
                                                                "exceeds the original cutoff"
                                                            ));
                                                        assert_eq!(waits, [2]);
                                                    }
                                                    with_pg(&i, |pg| {
                                                        let slot = pg
                                                            .inspect_complete_pending_command(
                                                                4,
                                                                &topology(),
                                                            )
                                                            .unwrap()
                                                            .unwrap();
                                                        assert_eq!(
                                                            slot.id.log_index().get(),
                                                            id.log_index().get() + 3
                                                        );
                                                        assert!(!slot.publication_started);
                                                    });
                                                    assert_eq!(owner(&i), staged);
                                                    &[(4, Install)]
                                                }
                                                _ => unreachable!(),
                                            };
                                            assert_eq!(*events.lock().unwrap(), expected);
                                            if fault == "part abort drive" {
                                                let abort_id = MetadataCommandId::new(
                                                    id.cluster_epoch(),
                                                    id.pg_id(),
                                                    crate::metadata_command::MetadataCommandLogIndex::new(
                                                        id.log_index().get() + 3,
                                                    ).unwrap(),
                                                );
                                                require_parked_part_aborted(&i, abort_id, &staged);
                                            }
                                            require_no_window_payload(&i, &staged.windows[2]);
                                        } else {
                                            let failed = bound
                                                .install()
                                                .err()
                                                .expect("malformed reply cannot confirm");
                                            assert!(failed.may_have_installed());
                                            let pending = i.f.observe();
                                            let failed = failed
                                                .retry()
                                                .err()
                                                .expect("crossed manifest cannot confirm");
                                            assert!(failed.error().to_string().contains(
                                                "differs from the exact unstarted pending slot"
                                            ));
                                            assert!(failed.may_have_installed());
                                            assert_eq!(i.f.observe(), pending);
                                            let installed = failed
                                                .retry()
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            assert_eq!(
                                                installed.id().log_index().get(),
                                                id.log_index().get() + 3
                                            );
                                            assert_eq!(i.f.observe(), pending);
                                            assert_eq!(owner(&i), staged);
                                            primary
                                                .server
                                                .test_require_window_primary_held(id.pg_id());
                                            assert_eq!(
                                                *calls.lock().unwrap(),
                                                [
                                                    Kind::MetadataCommandPgLockAcquire,
                                                    Kind::StagingParkedPartAbortInstall,
                                                    Kind::StagingParkedPartAbortInstall,
                                                    Kind::StagingStreamIntroductionContender,
                                                    Kind::StagingParkedPartAbortInstall,
                                                    Kind::StagingStreamIntroductionContender,
                                                ]
                                            );
                                            with_pg(&i, |pg| {
                                                let slot = pg
                                                    .inspect_complete_pending_command(
                                                        4,
                                                        &topology(),
                                                    )
                                                    .unwrap()
                                                    .unwrap();
                                                assert_eq!(slot.id, installed.id());
                                                assert!(!slot.publication_started);
                                            });
                                            if fault == "part abort finish" {
                                                let abort_id = installed.id();
                                                let events = part_abort_finish_faults(&i, fault);
                                                use Kind::{
                                                    MetadataCommandApplyAndRecord as Apply,
                                                    MetadataCommandPendingSlotRemove as Retire,
                                                    MetadataCommandPgLockRelease as ReleaseSection,
                                                    MetadataCommandPublicationStart as Publish,
                                                };
                                                let expected = [
                                                    (4, Publish),
                                                    (4, Publish),
                                                    (0, Apply),
                                                    (4, Apply),
                                                    (1, Apply),
                                                    (2, Apply),
                                                    (2, Apply),
                                                    (3, Apply),
                                                    (4, Retire),
                                                    (4, Retire),
                                                    (4, ReleaseSection),
                                                ];
                                                let failure = installed.finish().err().unwrap();
                                                assert!(failure
                                                    .error()
                                                    .to_string()
                                                    .contains("publication marker"));
                                                assert_eq!(*events.lock().unwrap(), expected[..1]);
                                                with_pg(&i, |pg| {
                                                    let slot = pg
                                                        .inspect_complete_pending_command(
                                                            4,
                                                            &topology(),
                                                        )
                                                        .unwrap()
                                                        .unwrap();
                                                    assert_eq!(slot.id, abort_id);
                                                    assert!(slot.publication_started);
                                                });
                                                let failure = failure.retry().err().unwrap();
                                                assert!(failure
                                                    .error()
                                                    .to_string()
                                                    .contains("replica application"));
                                                assert_eq!(*events.lock().unwrap(), expected[..6]);
                                                let failure = failure.retry().err().unwrap();
                                                assert!(failure
                                                    .error()
                                                    .to_string()
                                                    .contains("pending-slot retirement"));
                                                assert_eq!(*events.lock().unwrap(), expected[..9]);
                                                require_parked_part_aborted(&i, abort_id, &staged);
                                                let complete = failure
                                                    .retry()
                                                    .unwrap_or_else(|e| panic!("{}", e.error()));
                                                assert_eq!(*events.lock().unwrap(), expected[..10]);
                                                primary
                                                    .server
                                                    .test_require_window_primary_held(id.pg_id());
                                                complete.release_section().unwrap();
                                                primary
                                                    .server
                                                    .test_require_window_primary_released(
                                                        id.pg_id(),
                                                    );
                                                assert_eq!(*events.lock().unwrap(), expected);
                                                require_parked_part_aborted(&i, abort_id, &staged);
                                                require_no_window_payload(&i, &staged.windows[2]);
                                            } else if fault != "part abort" {
                                                let abort_id = installed.id();
                                                let events = part_abort_finish_faults(&i, fault);
                                                use Kind::{
                                                    MetadataCommandApplyAndRecord as Apply,
                                                    MetadataCommandPendingSlotRemove as Retire,
                                                    MetadataCommandPgLockRelease as Release,
                                                    MetadataCommandPublicationStart as Publish,
                                                };
                                                if fault.starts_with("part abort retry") {
                                                    let completed = installed
                                                        .finish_with_retry()
                                                        .unwrap_or_else(|e| {
                                                            panic!("{}: {}", e.stop(), e.error())
                                                        });
                                                    primary
                                                        .server
                                                        .test_require_window_primary_held(
                                                            id.pg_id(),
                                                        );
                                                    completed.release_section().unwrap();
                                                    primary
                                                        .server
                                                        .test_require_window_primary_released(
                                                            id.pg_id(),
                                                        );
                                                    let expected: &[_] =
                                                        if fault == "part abort retry" {
                                                            &[
                                                                (4, Publish),
                                                                (4, Publish),
                                                                (0, Apply),
                                                                (4, Apply),
                                                                (1, Apply),
                                                                (2, Apply),
                                                                (3, Apply),
                                                                (4, Retire),
                                                                (4, Retire),
                                                                (4, Release),
                                                            ]
                                                        } else {
                                                            &[
                                                                (4, Publish),
                                                                (0, Apply),
                                                                (4, Apply),
                                                                (1, Apply),
                                                                (2, Apply),
                                                                (2, Apply),
                                                                (3, Apply),
                                                                (4, Retire),
                                                                (4, Release),
                                                            ]
                                                        };
                                                    assert_eq!(*events.lock().unwrap(), expected);
                                                    require_parked_part_aborted(
                                                        &i, abort_id, &staged,
                                                    );
                                                    require_no_window_payload(
                                                        &i,
                                                        &staged.windows[2],
                                                    );
                                                } else {
                                                    let mut waits = Vec::new();
                                                    let mut expired = None;
                                                    let stopped = installed.finish_with_wait(|delay| {
                                                    waits.push(delay.as_millis());
                                                    if fault == "part abort cutoff" {
                                                        expired = Some(crate::clock::test_time_override_guard(u64::MAX));
                                                    }
                                                }).err().expect("abort must stop without more effects");
                                                    drop(expired);
                                                    assert_eq!(stopped.id(), abort_id);
                                                    let (stop, error, expected_waits, expected_events): (_, _, &[_], &[_]) = match fault {
                                                    "part abort integrity" => ("does not permit exact retry", "replica application", &[], &[(4, Publish), (0, Apply), (4, Apply), (1, Apply), (2, Apply)]),
                                                    "part abort exhausted" => ("retry budget exhausted", "publication marker", &[2, 4], &[(4, Publish); 3]),
                                                    "part abort cutoff" => ("exceeds the original cutoff", "publication marker", &[2], &[(4, Publish)]),
                                                    _ => unreachable!(),
                                                };
                                                    assert!(stopped
                                                        .stop()
                                                        .to_string()
                                                        .contains(stop));
                                                    assert!(stopped
                                                        .error()
                                                        .to_string()
                                                        .contains(error));
                                                    assert_eq!(waits, expected_waits);
                                                    assert_eq!(
                                                        *events.lock().unwrap(),
                                                        expected_events
                                                    );
                                                    with_pg(&i, |pg| {
                                                        let slot = pg
                                                            .inspect_complete_pending_command(
                                                                4,
                                                                &topology(),
                                                            )
                                                            .unwrap()
                                                            .unwrap();
                                                        assert_eq!(slot.id, abort_id);
                                                        assert!(slot.publication_started);
                                                    });
                                                    let state = i.f.observe();
                                                    drop(stopped);
                                                    assert_eq!(i.f.observe(), state);
                                                    assert_eq!(
                                                        *events.lock().unwrap(),
                                                        expected_events
                                                    );
                                                }
                                            }
                                        }
                                    } else {
                                        let failure = result
                                            .err()
                                            .expect("PUT cannot reopen as UploadPart abort");
                                        assert!(failure
                                            .error()
                                            .to_string()
                                            .contains("requires an UploadPart stream"));
                                        assert!(calls.lock().unwrap().is_empty());
                                    }
                                } else if abort_after_eof_snapshot {
                                    use Kind::{
                                        MetadataCommandApplyAndRecord as Apply,
                                        MetadataCommandPendingSlotRemove as Retire,
                                        MetadataCommandPgLockAcquire as Acquire,
                                        MetadataCommandPgLockRelease as Release,
                                        MetadataCommandPublicationStart as Publish,
                                        StagingParkedPartAbortInstall as Install,
                                        StagingStreamIntroductionContender as Inspect,
                                        StagingStreamPartSnapshot as Snapshot,
                                    };
                                    let staged = owner(&i);
                                    let events = part_abort_finish_faults(&i, fault);
                                    let admission = i.f.handle.admit_current_route().unwrap();
                                    let eof = parked
                                        .reopen_part_eof(&admission)
                                        .unwrap_or_else(|failure| panic!("{}", failure.error()));
                                    let failed = eof
                                        .prepare_snapshot()
                                        .err()
                                        .expect("malformed read-only snapshot must fail");
                                    assert_eq!(
                                        *events.lock().unwrap(),
                                        [(4, Acquire), (4, Snapshot)]
                                    );
                                    assert_eq!(i.f.observe(), final_state);
                                    primary.server.test_require_window_primary_held(id.pg_id());
                                    let confirmed = failed
                                        .abort()
                                        .ok()
                                        .expect("original held section can abort");
                                    assert!(confirmed.section_release_error.is_none());
                                    assert_eq!(
                                        confirmed.id.log_index().get(),
                                        id.log_index().get() + 3
                                    );
                                    assert_eq!(
                                        *events.lock().unwrap(),
                                        [
                                            (4, Acquire),
                                            (4, Snapshot),
                                            (4, Install),
                                            (4, Inspect),
                                            (4, Publish),
                                            (0, Apply),
                                            (4, Apply),
                                            (1, Apply),
                                            (2, Apply),
                                            (3, Apply),
                                            (4, Retire),
                                            (4, Release),
                                        ]
                                    );
                                    primary
                                        .server
                                        .test_require_window_primary_released(id.pg_id());
                                    require_parked_part_aborted(&i, confirmed.id, &staged);
                                    require_no_window_payload(&i, &staged.windows[2]);
                                } else if fault == "part EOF" || abort_after_eof_reopen {
                                    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                                    let replies = Arc::clone(&calls);
                                    primary.server.set_response_frame_test_hook(Arc::new(
                                        move |kind, frame| {
                                            let mut calls = replies.lock().unwrap();
                                            let first = !calls.contains(&kind);
                                            calls.push(kind);
                                            if first
                                                && matches!(
                                                    kind,
                                                    Kind::MetadataCommandReplicaState
                                                        | Kind::StagingStreamPartSnapshot
                                                )
                                            {
                                                assert!(rpc::decode_storage_rpc_response_payload(
                                                    &frame.payload
                                                )
                                                .unwrap()
                                                .is_ok());
                                                frame.payload =
                                                    rpc::encode_storage_rpc_success_response(
                                                        b"malformed UploadPart EOF response",
                                                    );
                                                rpc::set_storage_rpc_response_connection_reusable(
                                                    &mut frame.payload,
                                                    true,
                                                )
                                                .unwrap();
                                            }
                                        },
                                    ));
                                    let admission = i.f.handle.admit_current_route().unwrap();
                                    let failure = match parked.reopen_part_eof(&admission) {
                                        Ok(_) => panic!("first UploadPart EOF reopen must fail"),
                                        Err(failure) => failure,
                                    };
                                    if matches!(target, StagingTarget::StreamPut) {
                                        assert!(failure
                                            .error()
                                            .to_string()
                                            .contains("requires an UploadPart"));
                                        assert!(calls.lock().unwrap().is_empty());
                                    } else {
                                        assert!(calls
                                            .lock()
                                            .unwrap()
                                            .contains(&Kind::MetadataCommandReplicaState));
                                        assert_eq!(i.f.observe(), final_state);
                                        drop(admission);
                                        let fresh = i.f.handle.admit_current_route().unwrap();
                                        if abort_after_eof_reopen {
                                            use Kind::{
                                                MetadataCommandApplyAndRecord as Apply,
                                                MetadataCommandPendingSlotRemove as Retire,
                                                MetadataCommandPgLockAcquire as Acquire,
                                                MetadataCommandPgLockRelease as Release,
                                                MetadataCommandPublicationStart as Publish,
                                                StagingParkedPartAbortInstall as Install,
                                                StagingStreamIntroductionContender as Inspect,
                                            };
                                            let before = calls.lock().unwrap();
                                            assert_eq!(
                                                before
                                                    .iter()
                                                    .filter(|&&kind| kind == Acquire)
                                                    .count(),
                                                1
                                            );
                                            assert!(!before.iter().any(|&kind| matches!(
                                                kind,
                                                Kind::StagingStreamPartSnapshot
                                                    | Kind::StagingStreamPartPrepare
                                                    | Kind::StagingStreamPartInstall
                                                    | Install
                                                    | Publish
                                                    | Apply
                                            )));
                                            drop(before);
                                            let staged = owner(&i);
                                            let events = part_abort_finish_faults(
                                                &i,
                                                "part abort request after EOF",
                                            );
                                            let confirmed = failure
                                                .abort(&fresh)
                                                .ok()
                                                .expect("failed read-only EOF can abort");
                                            assert!(confirmed.section_release_error.is_none());
                                            assert_eq!(
                                                confirmed.id.log_index().get(),
                                                id.log_index().get() + 3
                                            );
                                            assert_eq!(
                                                *events.lock().unwrap(),
                                                [
                                                    (4, Acquire),
                                                    (4, Install),
                                                    (4, Inspect),
                                                    (4, Publish),
                                                    (0, Apply),
                                                    (4, Apply),
                                                    (1, Apply),
                                                    (2, Apply),
                                                    (3, Apply),
                                                    (4, Retire),
                                                    (4, Release),
                                                ]
                                            );
                                            primary
                                                .server
                                                .test_require_window_primary_released(id.pg_id());
                                            require_parked_part_aborted(&i, confirmed.id, &staged);
                                            require_no_window_payload(&i, &staged.windows[2]);
                                        } else {
                                            let eof = failure
                                                .retry(&fresh)
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            let failed = match eof.prepare_snapshot() {
                                                Ok(_) => {
                                                    panic!(
                                                        "malformed UploadPart snapshot must fail"
                                                    )
                                                }
                                                Err(failed) => failed,
                                            };
                                            assert_eq!(i.f.observe(), final_state);
                                            primary
                                                .server
                                                .test_require_window_primary_held(id.pg_id());
                                            let prepared = failed
                                                .retry()
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            let owner = owner(&i);
                                            let captured = prepared.test_snapshot();
                                            assert_eq!(
                                                captured.auth_snapshot.session.session_id,
                                                i.request.session_id
                                            );
                                            assert_eq!(
                                                captured.auth_snapshot.session.next_segment_vid,
                                                owner.windows[2].start
                                            );
                                            assert_eq!(
                                                captured.part_generation_id,
                                                owner.subject.payload_generation
                                            );
                                            let upload = i.upload.as_ref().unwrap();
                                            with_pg(&i, |pg| {
                                                assert_eq!(
                                                    captured.auth_snapshot.upload,
                                                    pg.get_multipart_upload(&upload.upload_id)
                                                        .unwrap()
                                                );
                                                assert_eq!(
                                                    captured.auth_snapshot.staging_segments,
                                                    [
                                                        first_segment.clone(),
                                                        expected_second.clone()
                                                    ]
                                                );
                                            });
                                            let calls = calls.lock().unwrap();
                                            assert_eq!(
                                                calls
                                                    .iter()
                                                    .filter(|&&kind| kind
                                                        == Kind::MetadataCommandPgLockAcquire)
                                                    .count(),
                                                2
                                            );
                                            assert_eq!(
                                                calls
                                                    .iter()
                                                    .filter(|&&kind| kind
                                                        == Kind::StagingStreamPartSnapshot)
                                                    .count(),
                                                2
                                            );
                                            primary
                                                .server
                                                .test_require_window_primary_held(id.pg_id());
                                        }
                                    }
                                } else if reserved_part_eof {
                                    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                                    let replies = Arc::clone(&calls);
                                    primary.server.set_response_frame_test_hook(Arc::new(
                                        move |kind, frame| {
                                            if !matches!(
                                                kind,
                                                Kind::MetadataCommandPgLockAcquire
                                                    | Kind::StagingStreamPartSnapshot
                                                    | Kind::StagingStreamPartPrepare
                                                    | Kind::StagingStreamPartInstall
                                            ) {
                                                return;
                                            }
                                            let mut calls = replies.lock().unwrap();
                                            let first = !calls.contains(&kind);
                                            calls.push(kind);
                                            if first && kind == Kind::StagingStreamPartPrepare {
                                                assert!(rpc::decode_storage_rpc_response_payload(
                                                    &frame.payload
                                                )
                                                .unwrap()
                                                .is_ok());
                                                frame.payload = rpc::encode_storage_rpc_error_response(
                                                    &rpc::StorageRpcErrorResponse {
                                                        code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                                        message: "transient UploadPart prepare".into(),
                                                    },
                                                ).unwrap();
                                                rpc::set_storage_rpc_response_connection_reusable(
                                                    &mut frame.payload,
                                                    true,
                                                )
                                                .unwrap();
                                            }
                                        },
                                    ));
                                    let admission = i.f.handle.admit_current_route().unwrap();
                                    let route = admission
                                        .active_multipart_object_route(
                                            &i.request.bucket,
                                            &i.request.key,
                                        )
                                        .unwrap();
                                    let StagingTarget::UploadPart {
                                        upload_id,
                                        part_number,
                                        ..
                                    } = &target
                                    else {
                                        unreachable!()
                                    };
                                    let input = crate::StreamPartFinalizeInput {
                                        upload_id,
                                        part_number: *part_number,
                                        session_id: &i.request.session_id,
                                        total_size: first_segment.size + expected_second.size,
                                        payload_crc64: checksum::crc64::combine(
                                            first_segment.payload_crc64,
                                            expected_second.payload_crc64,
                                            expected_second.size,
                                        ) ^ u64::from(
                                            fault == "part EOF crossed body",
                                        ),
                                    };
                                    let bucket_pg =
                                        PgId::new(topology().bucket_pg_for(&i.request.bucket));
                                    assert_ne!(bucket_pg, id.pg_id());
                                    let bucket_primary =
                                        i.f.map.pg_route(bucket_pg).unwrap().primary_node_id();
                                    let bucket_node = i.f.node(bucket_primary);
                                    let reservations = || {
                                        bucket_node
                                            .get_pg(bucket_pg.get())
                                            .unwrap()
                                            .durable_bucket_write_reservations(&i.request.bucket)
                                            .unwrap()
                                    };
                                    let before_scope = reservations();
                                    let mut stopped_proofs = None;
                                    if reserved_reopen_cleanup {
                                        use Kind::{
                                            MetadataCommandApplyAndRecord as Apply,
                                            MetadataCommandPendingSlotRemove as Retire,
                                            MetadataCommandPgLockAcquire as Acquire,
                                            MetadataCommandPgLockRelease as Release,
                                            MetadataCommandPublicationStart as Publish,
                                            MetadataCommandReplicaState as Reinspect,
                                            StagingParkedPartAbortInstall as Install,
                                            StagingStreamIntroductionContender as Inspect,
                                        };
                                        if reserved_reopen_release_failure {
                                            bucket_node.get_pg(bucket_pg.get()).unwrap().conn.execute_batch(
                                                "CREATE TEMP TRIGGER reject_finalizer_release BEFORE DELETE ON bucket_write_reservations
                                                 BEGIN SELECT RAISE(ABORT, 'reject finalizer release'); END;"
                                            ).unwrap();
                                        }
                                        let seen =
                                            Arc::new(std::sync::Mutex::new((Vec::new(), None)));
                                        let release_replies = Arc::new(AtomicUsize::new(0));
                                        let section_released =
                                            Arc::new(std::sync::atomic::AtomicBool::new(false));
                                        let failed_read = if preparation_with_lost_release
                                            || unsent_with_lost_release
                                        {
                                            Kind::StagingStreamPartPrepare
                                        } else if reserved_snapshot_lost_release {
                                            Kind::StagingStreamPartSnapshot
                                        } else {
                                            Reinspect
                                        };
                                        for peer in &i.f.remote {
                                            let is_primary = peer.node == primary.node;
                                            let is_bucket = peer.node == bucket_primary;
                                            if !is_primary && !is_bucket {
                                                continue;
                                            }
                                            let release_replies = Arc::clone(&release_replies);
                                            let section_released = Arc::clone(&section_released);
                                            let observed = Arc::clone(&seen);
                                            let bucket = i.request.bucket.clone();
                                            let read_bucket = Arc::clone(&bucket_node);
                                            peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                            if is_bucket && kind == Kind::ProofRelease && reserved_reopen_lost_release {
                                                if reserved_snapshot_lost_release {
                                                    assert!(section_released.load(Ordering::SeqCst),
                                                        "bucket release must follow object section release");
                                                }
                                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                                if release_replies.fetch_add(1, Ordering::SeqCst) == 0 {
                                                    crate::node_runtime::server::StorageNodeServer::test_lose_proof_release_reply();
                                                }
                                            }
                                            if !is_primary { return; }
                                            let mut seen = observed.lock().unwrap();
                                            seen.0.push(kind);
                                            if kind == Release && reserved_snapshot_lost_release {
                                                assert!(!section_released.swap(true, Ordering::SeqCst));
                                                if snapshot_release_unconfirmed {
                                                    frame.payload = rpc::encode_storage_rpc_success_response(b"malformed object release acknowledgement");
                                                }
                                            }
                                            if kind == failed_read {
                                                assert!(seen.1.is_none(), "no implicit EOF reopen retry");
                                                seen.1 = Some(read_bucket.get_pg(bucket_pg.get()).unwrap()
                                                    .durable_bucket_write_reservations(&bucket).unwrap());
                                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                                if preparation_with_lost_release || unsent_with_lost_release {
                                                    let reply = rpc::decode_storage_rpc_response_payload(&frame.payload)
                                                        .unwrap().expect("receiver must prepare the exact command before its reply is replaced");
                                                    assert!(rpc::complete_applied::decode(&reply[38..]).is_ok());
                                                    if preparation_with_lost_release {
                                                        frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                                            code: rpc::StorageRpcErrorCode::ResourceExhausted,
                                                            message: "withheld read-only preparation confirmation".into(),
                                                        }).unwrap();
                                                        rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                                    }
                                                } else if !declined_with_lost_release {
                                                    frame.payload = rpc::encode_storage_rpc_success_response(b"malformed reserved EOF read");
                                                    rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                                }
                                            }
                                        }));
                                        }
                                        let staged = owner(&i);
                                        let mut decisions = 0;
                                        let error = parked
                                            .finish_upload_part_eof::<(), &str>(
                                                &admission,
                                                &input,
                                                |logical| {
                                                    assert!(declined_with_lost_release || preparation_with_lost_release || unsent_with_lost_release, "malformed read must stop before decision");
                                                    decisions += 1;
                                                    assert_eq!(logical.staged_size, input.total_size);
                                                    assert_eq!(logical.staged_payload_crc64, input.payload_crc64);
                                                    if declined_with_lost_release {
                                                        Err("declined after valid snapshot")
                                                    } else {
                                                        if unsent_with_lost_release {
                                                            crate::node_client::UnixStorageNodeMetadataCommandSession::test_skip_next_stream_part_install_dispatch();
                                                        }
                                                        Ok(crate::PreparedStreamPartCommit {
                                                            value: (), last_modified: u64::MAX, checksum: None,
                                                        })
                                                    }
                                                },
                                            )
                                            .err()
                                            .expect("reserved EOF must stop before terminal installation");
                                        assert_eq!(
                                            decisions,
                                            usize::from(
                                                declined_with_lost_release
                                                    || preparation_with_lost_release
                                                    || unsent_with_lost_release
                                            )
                                        );
                                        assert_eq!(i.f.observe(), final_state);
                                        assert_eq!(owner(&i), staged);
                                        let seen = seen.lock().unwrap();
                                        assert_eq!(
                                            seen.0.iter().filter(|&&kind| kind == Acquire).count(),
                                            1
                                        );
                                        assert!(!seen.0.iter().any(|&kind| matches!(
                                            kind,
                                            Kind::StagingStreamPartInstall
                                                | Install
                                                | Publish
                                                | Apply
                                        )));
                                        assert_eq!(
                                            seen.0
                                                .iter()
                                                .filter(
                                                    |&&kind| kind == Kind::StagingStreamPartPrepare
                                                )
                                                .count(),
                                            usize::from(
                                                preparation_with_lost_release
                                                    || unsent_with_lost_release
                                            ),
                                        );
                                        assert_eq!(
                                            seen.0
                                                .iter()
                                                .filter(|&&kind| kind
                                                    == Kind::StagingStreamPartSnapshot)
                                                .count(),
                                            usize::from(reserved_snapshot_lost_release)
                                        );
                                        assert_eq!(
                                            seen.0.iter().filter(|&&kind| kind == Release).count(),
                                            usize::from(reserved_snapshot_lost_release)
                                        );
                                        let held =
                                            seen.1.clone().expect("proof present during reopen");
                                        assert_eq!(held.len(), before_scope.len() + 1);
                                        assert!(before_scope
                                            .iter()
                                            .all(|proof| held.contains(proof)));
                                        drop(seen);
                                        let released = if reserved_reopen_release_failure
                                            || reserved_reopen_lost_release
                                        {
                                            let failed = error
                                                .into_released_pre_install()
                                                .expect_err("failed release cannot expose abort");
                                            let recovery = failed
                                                .into_unconfirmed_release()
                                                .unwrap_or_else(|e| {
                                                    panic!(
                                                        "expected retained release custody: {e:?}"
                                                    )
                                                });
                                            let recovery = if reserved_reopen_release_failure {
                                                assert_eq!(reservations(), held);
                                                let recovery = recovery.reconcile().expect_err(
                                                    "release retry still hits SQL failure",
                                                );
                                                assert_eq!(reservations(), held);
                                                bucket_node
                                                    .get_pg(bucket_pg.get())
                                                    .unwrap()
                                                    .conn
                                                    .execute_batch(
                                                        "DROP TRIGGER reject_finalizer_release",
                                                    )
                                                    .unwrap();
                                                recovery
                                            } else {
                                                assert_eq!(
                                                    release_replies.load(Ordering::SeqCst),
                                                    1
                                                );
                                                assert_eq!(
                                                    reservations(),
                                                    before_scope,
                                                    "reply was lost after deletion"
                                                );
                                                recovery
                                            };
                                            let released = recovery
                                                .reconcile()
                                                .unwrap_or_else(|e| panic!("{e:?}"));
                                            if reserved_reopen_lost_release {
                                                assert_eq!(
                                                    release_replies.load(Ordering::SeqCst),
                                                    2,
                                                    "confirm absent exact proof once"
                                                );
                                            }
                                            assert_eq!(i.f.observe(), final_state);
                                            released
                                        } else {
                                            error
                                                .into_released_pre_install()
                                                .unwrap_or_else(|e| panic!("{e:?}"))
                                        };
                                        assert_eq!(reservations(), before_scope);
                                        if declined_with_lost_release {
                                            assert_eq!(
                                                released.request_error(),
                                                Some(&"declined after valid snapshot")
                                            );
                                            assert_eq!(decisions, 1);
                                        }
                                        if unsent_with_lost_release {
                                            assert!(
                                                format!("{released:?}").contains("NotInstalled")
                                            );
                                            assert_eq!(decisions, 1);
                                        }
                                        if snapshot_release_unconfirmed {
                                            assert!(released.into_abort().is_err(),
                                                "unconfirmed object section release must not allow reopening");
                                            assert_eq!(i.f.observe(), final_state);
                                        } else {
                                            let released = released
                                                .into_abort()
                                                .unwrap_or_else(|e| panic!("{e:?}"));
                                            let fresh = i.f.handle.admit_current_route().unwrap();
                                            let events = part_abort_finish_faults(
                                                &i,
                                                "part abort request after reserved EOF",
                                            );
                                            let confirmed = released
                                                .abort(&fresh)
                                                .ok()
                                                .expect("released EOF can abort");
                                            assert!(confirmed.section_release_error.is_none());
                                            assert_eq!(
                                                confirmed.id.log_index().get(),
                                                id.log_index().get() + 3
                                            );
                                            assert_eq!(
                                                *events.lock().unwrap(),
                                                [
                                                    (4, Acquire),
                                                    (4, Install),
                                                    (4, Inspect),
                                                    (4, Publish),
                                                    (0, Apply),
                                                    (4, Apply),
                                                    (1, Apply),
                                                    (2, Apply),
                                                    (3, Apply),
                                                    (4, Retire),
                                                    (4, Release),
                                                ]
                                            );
                                            primary
                                                .server
                                                .test_require_window_primary_released(id.pg_id());
                                            require_parked_part_aborted(&i, confirmed.id, &staged);
                                            require_no_window_payload(&i, &staged.windows[2]);
                                        }
                                    } else if drive_part {
                                        let trace = Arc::new(std::sync::Mutex::new(Vec::new()));
                                        let attempted = Arc::new(std::sync::Mutex::new(None));
                                        let command_reply = Arc::clone(&attempted);
                                        let replies = Arc::clone(&trace);
                                        if absent_slot {
                                            with_pg(&i, |pg| {
                                                pg.conn.execute_batch(
                                                "CREATE TEMP TRIGGER reject_part_install BEFORE INSERT ON metadata_command_pending_slot
                                                 BEGIN SELECT RAISE(ABORT, 'reject part before slot insertion'); END;"
                                            ).unwrap()
                                            });
                                        }
                                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                            use Kind::*;
                                            if !matches!(kind, MetadataCommandPgLockAcquire | StagingStreamPartSnapshot |
                                                StagingStreamPartPrepare | StagingStreamPartInstall | MetadataCommandPublicationStart |
                                                MetadataCommandApplyAndRecord | MetadataCommandPendingSlotRemove | MetadataCommandPgLockRelease) {
                                                return;
                                            }
                                            let mut calls = replies.lock().unwrap();
                                            let first = !calls.contains(&kind);
                                            calls.push(kind);
                                            if kind == StagingStreamPartPrepare {
                                                let reply = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                                                let prepared = rpc::complete_applied::decode(&reply[38..]).unwrap();
                                                *command_reply.lock().unwrap() = Some(checksum::sha256::digest(prepared.command));
                                            }
                                            if kind == StagingStreamPartInstall && (first || fault == "part EOF driver recovery" || absent_slot) {
                                                assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_err(), absent_slot);
                                                frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                                    code: rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain,
                                                    message: "lost driver installation confirmation".into(),
                                                }).unwrap();
                                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                            } else if tls && fault == "part EOF driver confirmed" && kind == MetadataCommandPgLockRelease {
                                                assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), b"");
                                                frame.payload = rpc::encode_storage_rpc_success_response(b"malformed driver release");
                                            }
                                        }));
                                        let staged = owner(&i);
                                        if fault == "part EOF driver crossed part"
                                            || fault == "part EOF driver crossed admission"
                                        {
                                            let before = i.f.observe();
                                            let bucket_writes = || {
                                                bucket_node
                                                    .get_pg(bucket_pg.get())
                                                    .unwrap()
                                                    .conn
                                                    .total_changes()
                                            };
                                            let writes = bucket_writes();
                                            let foreign = crate::StorageClusterRouteHandle::from_authorized_cluster(i.f.handle.current());
                                            let foreign_admission =
                                                foreign.admit_current_route().unwrap();
                                            let (selected_admission, input, diagnostic) = if fault
                                                == "part EOF driver crossed part"
                                            {
                                                (
                                                    &admission,
                                                    crate::StreamPartFinalizeInput {
                                                        part_number: input.part_number + 1,
                                                        ..input
                                                    },
                                                    "finalization input subject",
                                                )
                                            } else {
                                                (&foreign_admission, input, "original route admission domain and generation")
                                            };
                                            let result = parked.finish_upload_part_eof::<(), ()>(
                                                selected_admission,
                                                &input,
                                                |_| panic!("crossed request reached the decision"),
                                            );
                                            let error = result
                                                .err()
                                                .expect("crossed request before reservation");
                                            assert!(
                                                format!("{error:?}").contains(diagnostic),
                                                "{error:?}"
                                            );
                                            assert_eq!(bucket_writes(), writes, "crossed request acquired and released a reservation");
                                            assert_eq!(i.f.observe(), before);
                                            assert!(trace.lock().unwrap().is_empty());
                                        } else {
                                            let mut held = None;
                                            let decisions = std::cell::Cell::new(0);
                                            let result = parked.finish_upload_part_eof(
                                                &admission,
                                                &input,
                                                |logical| {
                                                    decisions.set(decisions.get() + 1);
                                                    held = Some(reservations());
                                                    assert_eq!(
                                                        logical.staged_payload_crc64,
                                                        input.payload_crc64
                                                    );
                                                    if fault == "part EOF driver declined" {
                                                        return Err("declined by request");
                                                    }
                                                    if uncertain_then_unsent {
                                                        crate::node_client::UnixStorageNodeMetadataCommandSession::test_skip_stream_part_install_after(1);
                                                    }
                                                    let checksum =
                                                        logical.upload_checksum.map(|_| {
                                                            crate::ChecksumBytes::new(
                                                                input.payload_crc64.to_be_bytes(),
                                                            )
                                                            .unwrap()
                                                        });
                                                    Ok(crate::PreparedStreamPartCommit {
                                                        value: "confirmed caller result",
                                                        last_modified: u64::MAX, checksum,
                                                    })
                                                },
                                            );
                                            let held = held.expect(
                                                "driver must own the reservation during decision",
                                            );
                                            let proof = BucketWriteReservationProof::from(
                                                held.iter()
                                                    .find(|r| !before_scope.contains(r))
                                                    .unwrap(),
                                            );
                                            assert_eq!(decisions.get(), 1);
                                            let terminal_index = id.log_index().get() + 3;
                                            let start = [
                                                Kind::MetadataCommandPgLockAcquire,
                                                Kind::StagingStreamPartSnapshot,
                                            ];
                                            match fault {
                                                "part EOF driver confirmed" => {
                                                    let confirmed =
                                                        result.unwrap_or_else(|error| {
                                                            panic!("{error:?}")
                                                        });
                                                    assert_eq!(
                                                        confirmed.outcome.value,
                                                        "confirmed caller result"
                                                    );
                                                    assert_eq!(
                                                        confirmed.section_release_error.is_some(),
                                                        tls
                                                    );
                                                    primary
                                                        .server
                                                        .test_require_window_primary_released(
                                                            id.pg_id(),
                                                        );
                                                    assert_eq!(*trace.lock().unwrap(), [start.as_slice(), &[
                                                        Kind::StagingStreamPartPrepare, Kind::StagingStreamPartInstall, Kind::StagingStreamPartInstall,
                                                        Kind::MetadataCommandPublicationStart, Kind::MetadataCommandApplyAndRecord,
                                                        Kind::MetadataCommandPendingSlotRemove, Kind::MetadataCommandPgLockRelease,
                                                    ]].concat());
                                                    require_parked_part_publication(
                                                        &i,
                                                        MetadataCommandId::new(
                                                            id.cluster_epoch(),
                                                            id.pg_id(),
                                                            MetadataCommandLogIndex::new(
                                                                terminal_index,
                                                            )
                                                            .unwrap(),
                                                        ),
                                                        &staged,
                                                        &proof,
                                                        &[
                                                            first_segment.clone(),
                                                            expected_second.clone(),
                                                        ],
                                                        confirmed.outcome.last_modified,
                                                    );
                                                    assert_ne!(confirmed.outcome.last_modified, u64::MAX,
                                                        "retained publication must use the storage-minted timestamp");
                                                    assert_eq!(reservations(), before_scope);
                                                }
                                                "part EOF driver declined" => {
                                                    let error = result
                                                        .err()
                                                        .expect("request classification");
                                                    assert_eq!(
                                                        error.request_error(),
                                                        Some(&"declined by request")
                                                    );
                                                    assert_eq!(
                                                        *trace.lock().unwrap(),
                                                        [
                                                            start.as_slice(),
                                                            &[Kind::MetadataCommandPgLockRelease]
                                                        ]
                                                        .concat()
                                                    );
                                                    assert_eq!(owner(&i), staged);
                                                    assert_eq!(reservations(), before_scope);
                                                }
                                                "part EOF driver recovery"
                                                | "part EOF driver absent slot"
                                                | "part EOF driver uncertain then unsent"
                                                | "part EOF driver uncertain then unsent absent slot" => {
                                                    let error = result.err().expect("uncertain terminal must not report success");
                                                    let stopped = error.recovery_required().expect(
                                                        "durable recovery owns the exact command",
                                                    );
                                                    assert_eq!(
                                                        stopped.id().log_index().get(),
                                                        terminal_index
                                                    );
                                                    let attempted_sha =
                                                        attempted.lock().unwrap().unwrap();
                                                    assert!(stopped.matches_command(
                                                        stopped.id(),
                                                        attempted_sha
                                                    ));
                                                    let retained = held
                                                        .iter()
                                                        .find(|record| {
                                                            stopped.matches_reservation(record)
                                                        })
                                                        .unwrap();
                                                    assert!(proof.matches_record(retained));
                                                    assert!(before_scope
                                                        .iter()
                                                        .all(|record| !stopped
                                                            .matches_reservation(record)));
                                                    let mut crossed = retained.clone();
                                                    crossed.owner_token.push_str("-crossed");
                                                    assert!(!stopped.matches_reservation(&crossed));
                                                    assert_eq!(
                                                        format!("{:?}", stopped.stop),
                                                        if uncertain_then_unsent { "NonTransient" } else { "Exhausted" }
                                                    );
                                                    let mut expected = start.to_vec();
                                                    expected.push(Kind::StagingStreamPartPrepare);
                                                    expected.extend(std::iter::repeat_n(
                                                        Kind::StagingStreamPartInstall,
                                                        if uncertain_then_unsent { 1 } else { 3 },
                                                    ));
                                                    assert_eq!(*trace.lock().unwrap(), expected);
                                                    if uncertain_then_unsent {
                                                        let diagnostic = format!("{:?}", stopped.error);
                                                        assert!(diagnostic.contains("Installation(Store(OperationDeadlineExceeded"));
                                                        assert!(diagnostic.contains("start metadata command session RPC"));
                                                    }
                                                    assert_eq!(owner(&i), staged);
                                                    assert_eq!(reservations(), held);
                                                    with_pg(&i, |pg| {
                                                        let slot = pg
                                                            .inspect_complete_pending_command(
                                                                4,
                                                                &topology(),
                                                            )
                                                            .unwrap();
                                                        if absent_slot {
                                                            assert!(
                                                                slot.is_none(),
                                                                "no command was installed"
                                                            );
                                                            pg.conn.execute_batch("DROP TRIGGER reject_part_install").unwrap();
                                                            let command = MetadataCommandEnvelope::new(
                                                                stopped.id(),
                                                                MetadataCommandPayload::ReserveObjectVersion(
                                                                    crate::metadata_command::ReserveObjectVersionCommand::new(
                                                                        i.request.bucket.clone(), i.request.key.clone(),
                                                                        crate::VersionId::from_u64(17),
                                                                    ),
                                                                ),
                                                            );
                                                            let replacement =
                                                                ContextualCommand::decode_field(
                                                                    command,
                                                                    &[1, 0, 0],
                                                                    &topology(),
                                                                )
                                                                .unwrap();
                                                            let replacement_sha = replacement
                                                                .encode_command()
                                                                .unwrap()
                                                                .command_sha256();
                                                            complete_pending::install(
                                                                &mut replacement.into_submission(),
                                                                pg,
                                                            )
                                                            .unwrap();
                                                            let slot = pg
                                                                .inspect_complete_pending_command(
                                                                    4,
                                                                    &topology(),
                                                                )
                                                                .unwrap()
                                                                .unwrap();
                                                            assert_eq!(slot.id, stopped.id());
                                                            assert_ne!(
                                                                replacement_sha,
                                                                attempted_sha
                                                            );
                                                            assert!(!stopped.matches_command(
                                                                slot.id,
                                                                replacement_sha
                                                            ));
                                                            assert!(stopped
                                                                .matches_reservation(retained));
                                                        } else {
                                                            let slot = slot.unwrap();
                                                            assert_eq!(slot.id, stopped.id());
                                                            assert!(!slot.publication_started);
                                                        }
                                                        assert_eq!(
                                                            pg.metadata_command_replica_state()
                                                                .unwrap()
                                                                .applied_log_index,
                                                            terminal_index - 1
                                                        );
                                                    });
                                                    let recovery_only = error.into_released_pre_install()
                                                        .expect_err("ambiguous install cannot yield an abort handoff");
                                                    assert!(recovery_only.into_unconfirmed_release().is_err(),
                                                        "ambiguous install cannot yield a proof-release retry");
                                                    stopped_proofs = Some(held);
                                                }
                                                _ => unreachable!(),
                                            }
                                        }
                                    } else {
                                        route
                                        .with_stream_part_finalization_scope(&input, |scope| {
                                            let held = reservations();
                                            assert_eq!(held.len(), before_scope.len() + 1);
                                            let before = i.f.observe();
                                            let crossed = crate::StreamPartFinalizeInput {
                                                part_number: input.part_number + 1,
                                                ..input
                                            };
                                            let rejected = parked
                                                .bind_part_eof_reservation(
                                                    &admission, scope, &crossed,
                                                )
                                                .err()
                                                .expect("crossed part must fail before reopening");
                                            assert!(rejected
                                                .error()
                                                .to_string()
                                                .contains("finalization input subject"));
                                            let foreign = i.f.handle.admit_current_route().unwrap();
                                            let rejected = rejected
                                                .retry(&foreign, scope, &input)
                                                .err()
                                                .expect(
                                                    "a scope from another admission must not bind",
                                                );
                                            assert!(rejected
                                                .error()
                                                .to_string()
                                                .contains("original admitted primary route"));
                                            assert!(calls.lock().unwrap().is_empty());
                                            assert_eq!(i.f.observe(), before);
                                            let reserved = rejected
                                                .retry(&admission, scope, &input)
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            let snapshot = reserved
                                                .prepare_snapshot()
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            if fault == "part EOF crossed body" {
                                                let failure = snapshot.decide::<(), ()>(|_| panic!("crossed body reached decision"))
                                                    .err().expect("crossed EOF summary must fail before preparation");
                                                assert!(failure.storage_error().unwrap().to_string().contains("EOF body summary mismatch"));
                                                assert_eq!(*calls.lock().unwrap(), [
                                                    Kind::MetadataCommandPgLockAcquire,
                                                    Kind::StagingStreamPartSnapshot,
                                                ]);
                                                assert_eq!(i.f.observe(), before);
                                                assert_eq!(reservations(), held);
                                                return Ok(());
                                            }
                                            let decision_calls = std::cell::Cell::new(0);
                                            let value = Box::new(String::from("exact part result"));
                                            let value_address = &*value as *const String;
                                            let result = snapshot.decide(|logical| {
                                                decision_calls.set(decision_calls.get() + 1);
                                                assert_eq!(logical.staged_size, input.total_size);
                                                assert_eq!(logical.staged_payload_crc64, input.payload_crc64);
                                                let upload = i.upload.as_ref().unwrap();
                                                assert_eq!(logical.upload_checksum, upload.checksum);
                                                assert_eq!(logical.managed_encryption, upload.encryption.managed_encryption_algorithm());
                                                if fault == "part EOF request declined" {
                                                    return Err("declined UploadPart checksum decision");
                                                }
                                                let checksum = logical.upload_checksum.map(|config| {
                                                    assert_eq!(config.algorithm(), checksum::ChecksumAlgorithm::Crc64nvme);
                                                    crate::ChecksumBytes::new(logical.staged_payload_crc64.to_be_bytes()).unwrap()
                                                });
                                                Ok((checksum, value))
                                            });
                                            if fault == "part EOF request declined" {
                                                let failure = result.err().expect("declined request");
                                                assert_eq!(failure.request_error(), Some(&"declined UploadPart checksum decision"));
                                                assert_eq!(decision_calls.get(), 1);
                                                assert_eq!(*calls.lock().unwrap(), [
                                                    Kind::MetadataCommandPgLockAcquire,
                                                    Kind::StagingStreamPartSnapshot,
                                                ]);
                                                assert_eq!(i.f.observe(), before);
                                                assert_eq!(reservations(), held);
                                                return Ok(());
                                            }
                                            let preparation = result.unwrap_or_else(|e| panic!("{:?}", e.error()));
                                            let failed = preparation
                                                .prepare()
                                                .err()
                                                .expect("transient terminal preparation");
                                            assert!(matches!(
                                                failed.error(),
                                                crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                                    crate::StoreError::StorageRpcResourceExhausted { detail, .. }
                                                ) if detail.as_str() == "transient UploadPart prepare"
                                            ), "{:?}", failed.error());
                                            assert_eq!(i.f.observe(), before);
                                            primary
                                                .server
                                                .test_require_window_primary_held(id.pg_id());
                                            let prepared = failed
                                                .retry()
                                                .unwrap_or_else(|e| panic!("{}", e.error()));
                                            assert_eq!(
                                                prepared.id().log_index().get(),
                                                id.log_index().get() + 3
                                            );
                                            assert_eq!(i.f.observe(), before);
                                            assert_eq!(
                                                *calls.lock().unwrap(),
                                                [
                                                    Kind::MetadataCommandPgLockAcquire,
                                                    Kind::StagingStreamPartSnapshot,
                                                    Kind::StagingStreamPartPrepare,
                                                    Kind::StagingStreamPartPrepare,
                                                ]
                                            );
                                            if finish_part || stop_part {
                                                let terminal_id = prepared.id();
                                                let staged = owner(&i);
                                                let final_proof = BucketWriteReservationProof::from(
                                                    held.iter().find(|record| !before_scope.contains(record)).unwrap()
                                                );
                                                let dispatches = Arc::new(std::sync::Mutex::new(Vec::new()));
                                                for peer in &i.f.remote {
                                                    let dispatches = Arc::clone(&dispatches);
                                                    let node = peer.node.as_u32();
                                                    peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                                        use Kind::*;
                                                        if !matches!(kind, StagingStreamPartInstall | MetadataCommandPublicationStart |
                                                            MetadataCommandApplyAndRecord | MetadataCommandPendingSlotRemove |
                                                            MetadataCommandPgLockAcquire | MetadataCommandPgLockRelease |
                                                            StagingStreamPartPrepare | StagingStreamPartSnapshot) {
                                                            return;
                                                        }
                                                        let mut calls = dispatches.lock().unwrap();
                                                        let first = !calls.contains(&(node, kind));
                                                        calls.push((node, kind));
                                                        if (first && matches!(kind, StagingStreamPartInstall | MetadataCommandPendingSlotRemove))
                                                            || (fault == "part EOF retry exhausted" && kind == StagingStreamPartInstall) {
                                                            assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok(),
                                                                "lose only a successful {kind:?} response");
                                                            frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                                                code: if fault == "part EOF retry capacity" {
                                                                    rpc::StorageRpcErrorCode::ResourceExhausted
                                                                } else {
                                                                    rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain
                                                                },
                                                                message: "lost parked part terminal confirmation".into(),
                                                            }).unwrap();
                                                            rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                                        } else if tls && kind == MetadataCommandPgLockRelease {
                                                            assert_eq!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap(), b"");
                                                            frame.payload = rpc::encode_storage_rpc_success_response(b"malformed final section release");
                                                        }
                                                    }));
                                                }
                                                let failure = prepared.finish().err().expect("lost installation confirmation");
                                                assert!(failure.error().to_string().starts_with("remote UploadPart installation:"));
                                                assert_eq!(*dispatches.lock().unwrap(), [(4, Kind::StagingStreamPartInstall)]);
                                                assert_eq!(reservations(), held);
                                                assert_eq!(owner(&i), staged);
                                                if stop_part {
                                                    let pending = i.f.observe();
                                                    let (failure, stop, install_count) = match fault {
                                                        "part EOF retry capacity" => (
                                                            failure.test_retry_with_wait(|_| panic!("capacity must not back off")).err().unwrap(),
                                                            "NonTransient", 1,
                                                        ),
                                                        "part EOF retry cutoff" => {
                                                            let cutoff = failure.test_wall_cutoff();
                                                            let mut clock = None;
                                                            let stopped = failure.test_retry_with_wait(|delay| {
                                                                assert_eq!(delay, Duration::from_millis(2));
                                                                clock = Some(crate::clock::test_time_and_monotonic_override_guard(
                                                                    cutoff, crate::clock::monotonic_time_millis(),
                                                                ));
                                                            }).err().unwrap();
                                                            drop(clock);
                                                            (stopped, "Cutoff", 1)
                                                        }
                                                        "part EOF retry exhausted" => {
                                                            let failure = failure.test_retry_with_wait(|delay| {
                                                                assert_eq!(delay, Duration::from_millis(2));
                                                            }).err().unwrap();
                                                            let failure = failure.test_retry_with_wait(|delay| {
                                                                assert_eq!(delay, Duration::from_millis(4));
                                                            }).err().unwrap();
                                                            (failure.test_retry_with_wait(|_| panic!("exhaustion must not back off")).err().unwrap(), "Exhausted", 3)
                                                        }
                                                        _ => unreachable!(),
                                                    };
                                                    assert_eq!(format!("{:?}", failure.retry_stop().unwrap()), stop);
                                                    let stopped = failure.test_retry_with_wait(|_| panic!("a stop is sticky")).err().unwrap();
                                                    assert_eq!(format!("{:?}", stopped.retry_stop().unwrap()), stop);
                                                    assert_eq!(*dispatches.lock().unwrap(),
                                                        vec![(4, Kind::StagingStreamPartInstall); install_count]);
                                                    assert_eq!(decision_calls.get(), 1);
                                                    assert_eq!(owner(&i), staged);
                                                    assert_eq!(i.f.observe(), pending);
                                                    assert_eq!(reservations(), held);
                                                    stopped_proofs = Some(held);
                                                    return Ok(());
                                                }
                                                let failure = failure.retry().err().expect("lost retirement confirmation");
                                                assert!(failure.error().to_string().starts_with("remote UploadPart retirement:"));
                                                assert_eq!(reservations(), before_scope, "reservation is confirmed released before retirement");
                                                let completed = failure.retry().unwrap_or_else(|e| panic!("{}", e.error()));
                                                let confirmed_trace = [
                                                    (4, Kind::StagingStreamPartInstall),
                                                    (4, Kind::StagingStreamPartInstall),
                                                    (4, Kind::MetadataCommandPublicationStart),
                                                    (0, Kind::MetadataCommandApplyAndRecord),
                                                    (4, Kind::MetadataCommandApplyAndRecord),
                                                    (1, Kind::MetadataCommandApplyAndRecord),
                                                    (2, Kind::MetadataCommandApplyAndRecord),
                                                    (3, Kind::MetadataCommandApplyAndRecord),
                                                    (4, Kind::MetadataCommandPendingSlotRemove),
                                                    (4, Kind::MetadataCommandPendingSlotRemove),
                                                ];
                                                assert_eq!(*dispatches.lock().unwrap(), confirmed_trace);
                                                primary.server.test_require_window_primary_held(id.pg_id());
                                                let outcome = if tls {
                                                    let failure = completed.release().expect_err("malformed section release reply");
                                                    assert!(matches!(failure.error(), crate::StoreError::StorageRpc {
                                                        operation: "release complete primary section", detail, ..
                                                    } if detail.as_str() == "nonempty release acknowledgement"));
                                                    failure.into_confirmed_outcome()
                                                } else {
                                                    completed.release().unwrap_or_else(|e| panic!("{}", e.error()))
                                                };
                                                primary.server.test_require_window_primary_released(id.pg_id());
                                                assert_eq!(*dispatches.lock().unwrap(),
                                                    [confirmed_trace.as_slice(), &[(4, Kind::MetadataCommandPgLockRelease)]].concat());
                                                assert_eq!(&*outcome.value as *const String, value_address);
                                                assert_eq!(*outcome.value, "exact part result");
                                                require_parked_part_publication(
                                                    &i, terminal_id, &staged, &final_proof,
                                                    &[first_segment.clone(), expected_second.clone()], outcome.last_modified,
                                                );
                                                require_no_window_payload(&i, &staged.windows[2]);
                                            } else {
                                                drop(prepared);
                                                assert_eq!(reservations(), held);
                                            }
                                            assert_eq!(decision_calls.get(), 1);
                                            Ok::<(), std::convert::Infallible>(())
                                        })
                                        .unwrap()
                                        .unwrap();
                                    }
                                    assert_eq!(
                                        reservations(),
                                        stopped_proofs.unwrap_or(before_scope)
                                    );
                                } else if fault == "buffered" {
                                    require_published_successor(
                                        &i,
                                        &advanced,
                                        &first_segment,
                                        &expected_second,
                                        second.storage_bytes.len() as u64,
                                    );
                                    let next = owner(&i);
                                    let third_window = &next.windows[2];
                                    let mut third =
                                        crate::tests::sse_s3_segment_test_fixture(b"last", 2);
                                    let fresh = i.f.handle.admit_current_route().unwrap();
                                    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                                    let allocations = Arc::new(AtomicUsize::new(0));
                                    let malformed_reopen =
                                        Arc::new(std::sync::atomic::AtomicBool::new(true));
                                    for peer in &i.f.remote {
                                        let calls = Arc::clone(&calls);
                                        let allocations = Arc::clone(&allocations);
                                        let malformed_reopen = Arc::clone(&malformed_reopen);
                                        let is_primary = peer.node == primary.node;
                                        peer.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                            let mut calls = calls.lock().unwrap();
                                            let first = !calls.contains(&kind);
                                            calls.push(kind);
                                            if is_primary && kind == Kind::MetadataCommandReplicaState
                                                && malformed_reopen.swap(false, Ordering::SeqCst)
                                            {
                                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                                frame.payload = rpc::encode_storage_rpc_success_response(b"malformed buffered reopen");
                                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                            }
                                            if kind == Kind::ObjectStreamSegmentAppendPrepare {
                                                let body = rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().unwrap();
                                                if body.starts_with(b"SALR") {
                                                    allocations.fetch_add(1, Ordering::SeqCst);
                                                } else {
                                                    assert!(body.starts_with(b"SFOK"), "expected read-only file inspection");
                                                }
                                            }
                                            if first && kind == Kind::StagingShardAckRecord {
                                                crate::node_runtime::server::StorageNodeServer::test_lose_staging_ack_reply();
                                            } else if first && kind == Kind::MetadataCommandPendingSlotRemove {
                                                assert!(rpc::decode_storage_rpc_response_payload(&frame.payload).unwrap().is_ok());
                                                frame.payload = rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                                    code: rpc::StorageRpcErrorCode::MetadataCommandMutationUncertain,
                                                    message: "buffered append retirement reply fault".into(),
                                                }).unwrap();
                                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                            }
                                        }));
                                    }
                                    let count = |kind| {
                                        calls
                                            .lock()
                                            .unwrap()
                                            .iter()
                                            .filter(|&&seen| seen == kind)
                                            .count()
                                    };
                                    let foreign =
                                        crate::StorageClusterRouteHandle::from_authorized_cluster(
                                            i.f.handle.current(),
                                        );
                                    let crossed = foreign.admit_current_route().unwrap();
                                    let prepared_calls = std::cell::Cell::new(0);
                                    let prepared = &prepared_calls;
                                    let third_crypto = &mut third;
                                    let target = &next.subject.target;
                                    let generation = next.subject.payload_generation;
                                    let buffered = b"last".to_vec();
                                    let reopen = parked
                                        .append_buffered_bounded(
                                            &crossed,
                                            buffered.len() as u64,
                                            move |context| {
                                                let plaintext = buffered;
                                                prepared.set(prepared.get() + 1);
                                                assert_eq!(context.segment_index(), 2);
                                                match target {
                                                    StagingTarget::StreamPut => third_crypto
                                                        .encrypt_standard_segment_for_subject(
                                                            context.subject(),
                                                            2,
                                                            &plaintext,
                                                        ),
                                                    StagingTarget::UploadPart {
                                                        upload_id,
                                                        part_number,
                                                        ..
                                                    } => third_crypto
                                                        .encrypt_multipart_segment_for_subject(
                                                            context.subject(),
                                                            upload_id,
                                                            *part_number,
                                                            generation,
                                                            2,
                                                            &plaintext,
                                                        ),
                                                    StagingTarget::DirectPut => unreachable!(),
                                                }
                                                Ok::<_, std::convert::Infallible>((
                                                    third_crypto.storage_bytes.clone(),
                                                    third_crypto.payload_crc64,
                                                ))
                                            },
                                        )
                                        .err()
                                        .expect("crossed admission must reject reopen")
                                        .into_reopen()
                                        .ok()
                                        .expect("reopen must keep the uncalled buffer");
                                    assert!(reopen.error().to_string().contains(
                                        "original route admission domain and generation"
                                    ));
                                    assert_eq!(prepared_calls.get(), 0);
                                    assert!(calls.lock().unwrap().is_empty());
                                    let reopen = reopen
                                        .retry_bounded(&fresh)
                                        .err()
                                        .expect("malformed primary inspection must reject reopen")
                                        .into_reopen()
                                        .ok()
                                        .expect("inspection failure must keep the same buffer");
                                    assert!(matches!(
                                        reopen.error(),
                                        crate::node_runtime::pg_store::StagingWindowConfirmationError::Store(
                                            crate::StoreError::StorageRpc { operation: "decode primary window inspection", .. }
                                        ),
                                    ));
                                    assert_eq!(prepared_calls.get(), 0);
                                    assert_eq!(count(Kind::MetadataCommandPgLockAcquire), 1);
                                    assert_eq!(count(Kind::MetadataCommandReplicaState), 2);
                                    assert_eq!(allocations.load(Ordering::SeqCst), 0);
                                    assert_eq!(i.f.observe(), final_state);
                                    let parked = reopen.retry_bounded(&fresh).ok().expect(
                                        "bounded ack and retirement retries must park this segment",
                                    );
                                    let expected_shards =
                                        window_shards(third_window, &third.storage_bytes);
                                    assert_eq!(
                                        parked.observation().prefix.applied_log_index,
                                        id.log_index().get() + 3
                                    );
                                    primary
                                        .server
                                        .test_require_window_primary_released(id.pg_id());
                                    assert_eq!(allocations.load(Ordering::SeqCst), 1);
                                    // Allocation and read-only file binding share an opcode.
                                    assert_eq!(count(Kind::ObjectStreamSegmentAppendPrepare), 2);
                                    assert_eq!(
                                        count(Kind::StagingShardWrite),
                                        expected_shards.len()
                                    );
                                    assert_eq!(count(Kind::StagingShardAckRecord), 2);
                                    assert_eq!(count(Kind::StagingStreamAppendInstall), 1);
                                    assert_eq!(count(Kind::MetadataCommandApplyAndRecord), 5);
                                    assert_eq!(count(Kind::MetadataCommandPendingSlotRemove), 2);
                                    assert_eq!(prepared_calls.get(), 1);
                                    let after = owner(&i);
                                    assert_eq!(after.windows.len(), 4);
                                    assert_eq!(&after.windows[..3], &next.windows);
                                    assert_eq!(&after.references[..2], &next.references);
                                    assert_eq!(
                                        after.references[2].physical_vid,
                                        third_window.start
                                    );
                                    for member in 0..5 {
                                        let node = i.f.node(NodeId::new(member));
                                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                                        let segments =
                                            pg.list_stream_segments(&i.request.session_id).unwrap();
                                        assert_eq!(segments.len(), 3);
                                        assert_eq!(segments[0], first_segment);
                                        assert_eq!(segments[1], expected_second);
                                        assert_eq!(segments[2].segment_index, 2);
                                        assert_eq!(segments[2].segment_vid, third_window.start);
                                        assert_eq!(segments[2].segment_crc64, third.storage_crc64);
                                    }
                                    require_window_payload(
                                        &i,
                                        third_window,
                                        &third,
                                        &expected_shards,
                                        b"last",
                                    );
                                    require_no_window_payload(&i, &after.windows[3]);
                                    resumed_cursor = Some(third_window.end);
                                    buffered_third = true;
                                    drop(parked);
                                } else if matches!(
                                    fault,
                                    "resume" | "advanced resume" | "same-object resume"
                                ) {
                                    'reopen: {
                                        let fresh = i.f.handle.admit_current_route().unwrap();
                                        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
                                        let cross_prefix =
                                            Arc::new(std::sync::atomic::AtomicBool::new(true));
                                        let cross_final =
                                            Arc::new(std::sync::atomic::AtomicBool::new(false));
                                        let primary_range_seen =
                                            Arc::new(std::sync::atomic::AtomicBool::new(false));
                                        for node in [0, 4] {
                                            let attempts = Arc::clone(&calls);
                                            let cross_prefix = Arc::clone(&cross_prefix);
                                            let cross_final = Arc::clone(&cross_final);
                                            let primary_range_seen =
                                                Arc::clone(&primary_range_seen);
                                            i.f.remote(NodeId::new(node)).unwrap().server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                                            use rpc::complete_settled_prefix as wire;
                                            attempts.lock().unwrap().push((node, kind));
                                            if kind == Kind::MetadataCommandReplicaState {
                                                let decoded = rpc::decode_storage_rpc_response_payload_with_connection_disposition(&frame.payload).unwrap();
                                                let Ok(mut body) = decoded.response else { return };
                                                if body.starts_with(b"PLRG") {
                                                    assert_eq!(node, 4);
                                                    primary_range_seen.store(true, Ordering::SeqCst);
                                                    return;
                                                }
                                                if body.starts_with(b"WLRG") { return; }
                                                let final_recheck = node == 4
                                                    && primary_range_seen.load(Ordering::SeqCst)
                                                    && cross_final.swap(false, Ordering::SeqCst);
                                                if !cross_prefix.load(Ordering::SeqCst) && !final_recheck { return; }
                                                let offset = if node == 4 { 4 } else { 0 };
                                                let prefix = &mut body[offset..offset + wire::RESPONSE_BYTES];
                                                let request = wire::decode_request(&prefix[..wire::REQUEST_BYTES]).unwrap();
                                                let mut state = wire::decode_response(prefix, request).unwrap();
                                                state.applied_log_index += 1;
                                                prefix.copy_from_slice(&wire::encode_response(request, state));
                                                frame.payload = rpc::encode_storage_rpc_success_response(&body);
                                                rpc::set_storage_rpc_response_connection_reusable(&mut frame.payload, true).unwrap();
                                            }
                                        }));
                                        }
                                        let blocked = crate::clock::with_time_override(
                                            crate::clock::current_time_millis() + 1_000_000,
                                            || parked.resume(&fresh),
                                        )
                                        .err()
                                        .expect("expired parked cutoff");
                                        assert!(calls.lock().unwrap().is_empty());
                                        let blocked = blocked
                                            .into_parked()
                                            .resume(&fresh)
                                            .err()
                                            .expect("agreeing but different prefix");
                                        use crate::node_runtime::pg_store::StagingWindowConfirmationError as WindowError;
                                        let WindowError::Store(crate::StoreError::StorageRpc {
                                            failure,
                                            detail,
                                            ..
                                        }) = blocked.error()
                                        else {
                                            panic!(
                                                "unexpected crossed-prefix failure: {:?}",
                                                blocked.error()
                                            );
                                        };
                                        assert_eq!(
                                            *failure,
                                            rpc::StorageRpcErrorCode::PayloadDecode
                                        );
                                        assert!(
                                            detail
                                                .as_str()
                                                .contains("incomplete retained log coverage"),
                                            "{}",
                                            detail.as_str()
                                        );
                                        let mut read_attempts = vec![
                                            (4, Kind::MetadataCommandPgLockAcquire),
                                            (0, Kind::MetadataCommandReplicaState),
                                            (4, Kind::MetadataCommandReplicaState),
                                        ];
                                        let mut missed_range = read_attempts.clone();
                                        missed_range.push((0, Kind::MetadataCommandReplicaState));
                                        assert_eq!(*calls.lock().unwrap(), missed_range);
                                        assert_eq!(i.f.observe(), final_state);
                                        cross_prefix.store(false, Ordering::SeqCst);
                                        calls.lock().unwrap().clear();
                                        let original = id.log_index().get() + 2;
                                        let applied = if fault != "resume" {
                                            let next = settle_parked_version_reservation(
                                                &i,
                                                id,
                                                original + 1,
                                                fault == "same-object resume",
                                            );
                                            read_attempts.extend([
                                                (0, Kind::MetadataCommandReplicaState),
                                                (4, Kind::MetadataCommandReplicaState),
                                                (4, Kind::MetadataCommandReplicaState),
                                            ]);
                                            next
                                        } else {
                                            original
                                        };
                                        let after_contender = i.f.observe();
                                        let parked = blocked.into_parked();
                                        let parked = if fault == "same-object resume" {
                                            let failure = parked.resume(&fresh).err()
                                            .expect("same-object reservation must not pass the suffix proof");
                                            assert!(
                                                matches!(
                                                    failure.error(),
                                                    WindowError::UnverifiedPrefixAdvance(reason)
                                                        if reason.contains("parked append suffix command family or subject")
                                                ),
                                                "{:?}",
                                                failure.error()
                                            );
                                            assert!(primary_range_seen.load(Ordering::SeqCst));
                                            assert_eq!(
                                                *calls.lock().unwrap(),
                                                read_attempts[..read_attempts.len() - 1]
                                            );
                                            let parked = failure.into_parked();
                                            assert_eq!(
                                                parked.observation().prefix.applied_log_index,
                                                original
                                            );
                                            assert_eq!(i.f.observe(), after_contender);
                                            drop(parked);
                                            break 'reopen;
                                        } else if fault == "advanced resume" {
                                            cross_final.store(true, Ordering::SeqCst);
                                            let failure = parked.resume(&fresh).err()
                                            .expect("final primary disagreement must reject an otherwise verified suffix");
                                            assert!(
                                                matches!(
                                                    failure.error(),
                                                    WindowError::PrefixDisagreement
                                                ),
                                                "{:?}",
                                                failure.error()
                                            );
                                            assert!(!cross_final.load(Ordering::SeqCst));
                                            assert_eq!(*calls.lock().unwrap(), read_attempts);
                                            assert_eq!(i.f.observe(), after_contender);
                                            let parked = failure.into_parked();
                                            assert_eq!(
                                                parked.observation().prefix.applied_log_index,
                                                original
                                            );
                                            calls.lock().unwrap().clear();
                                            parked
                                        } else {
                                            parked
                                        };
                                        let resumed = parked
                                            .resume(&fresh)
                                            .unwrap_or_else(|e| panic!("{}", e.error()));
                                        assert_eq!(*calls.lock().unwrap(), read_attempts);
                                        assert_eq!(
                                            resumed.observation().prefix.applied_log_index,
                                            applied
                                        );
                                        assert_eq!(
                                            i.f.observe(),
                                            after_contender,
                                            "resume is read-only"
                                        );
                                        let next = owner(&i);
                                        let window = &next.windows[2];
                                        let mut third =
                                            crate::tests::sse_s3_segment_test_fixture(b"last", 2);
                                        let allocated = resumed
                                            .prepare_and_allocate(4, |context| {
                                                assert_eq!(context.segment_index(), 2);
                                                match &next.subject.target {
                                                    StagingTarget::StreamPut => third
                                                        .encrypt_standard_segment_for_subject(
                                                            context.subject(),
                                                            2,
                                                            b"last",
                                                        ),
                                                    StagingTarget::UploadPart {
                                                        upload_id,
                                                        part_number,
                                                        ..
                                                    } => third
                                                        .encrypt_multipart_segment_for_subject(
                                                            context.subject(),
                                                            upload_id,
                                                            *part_number,
                                                            next.subject.payload_generation,
                                                            2,
                                                            b"last",
                                                        ),
                                                    StagingTarget::DirectPut => unreachable!(),
                                                }
                                                Ok::<_, std::convert::Infallible>((
                                                    third.storage_bytes.clone(),
                                                    third.payload_crc64,
                                                ))
                                            })
                                            .unwrap_or_else(|e| panic!("{:?}", e.error()));
                                        assert_eq!(
                                            allocated.test_payload().0.segment_vid,
                                            window.start
                                        );
                                        assert_eq!(allocated.test_payload().1, third.storage_bytes);
                                        read_attempts
                                            .push((4, Kind::ObjectStreamSegmentAppendPrepare));
                                        assert_eq!(*calls.lock().unwrap(), read_attempts);
                                        resumed_cursor = Some(window.end);
                                        drop(allocated);
                                    }
                                } else {
                                    parked_after_admission = Some((
                                        parked,
                                        i.f.handle.clone(),
                                        id.log_index().get() + 2,
                                    ));
                                }
                            }
                            if !finish_part
                                && !installs_part_abort
                                && !abort_after_eof
                                && !stop_part
                                && !matches!(
                                    fault,
                                    "resume"
                                        | "advanced resume"
                                        | "same-object resume"
                                        | "buffered"
                                )
                            {
                                assert_eq!(i.f.observe(), final_state);
                            }
                            if finish_part || installs_part_abort || abort_after_eof {
                                let upload = with_pg(&i, |pg| {
                                    pg.get_multipart_upload(&i.upload.as_ref().unwrap().upload_id)
                                        .unwrap()
                                });
                                require_window_payload_with_encryption(
                                    &i,
                                    &first.windows[0],
                                    &upload.encryption,
                                    &crypto,
                                    &shards,
                                    b"data",
                                );
                                require_window_payload_with_encryption(
                                    &i,
                                    window,
                                    &upload.encryption,
                                    &second,
                                    &expected_shards,
                                    b"next",
                                );
                            } else {
                                require_window_payload(
                                    &i,
                                    window,
                                    &second,
                                    &expected_shards,
                                    b"next",
                                );
                                require_payload(&i, &first, &crypto, &shards);
                            }
                            published_second = Some(expected_second);
                        }
                    }
                    if !finish_part && !stop_part && !installs_part_abort && !abort_after_eof {
                        with_pg(&i, |pg| {
                            let session = pg.get_stream_upload(&i.request.session_id).unwrap();
                            assert_eq!(
                                session.next_segment_vid,
                                resumed_cursor.unwrap_or(advanced.windows[1].end)
                            );
                            assert_eq!(
                                pg.list_stream_segments(&i.request.session_id)
                                    .unwrap()
                                    .len(),
                                if buffered_third {
                                    3
                                } else if published_second.is_some() {
                                    2
                                } else {
                                    1
                                }
                            );
                        });
                        if buffered_third {
                            assert!(published_second.is_some());
                        } else if let Some(second_row) = published_second {
                            require_published_successor(
                                &i,
                                &advanced,
                                &first_segment,
                                &second_row,
                                second.storage_bytes.len() as u64,
                            );
                        } else {
                            assert_eq!(owner(&i), advanced);
                        }
                    }
                    if !stop_part {
                        assert_eq!(reservations(&i), proofs);
                    }
                    assert_eq!(
                        first.resources.creation,
                        if i.upload.is_some() {
                            ResourceResponsibility::ReleaseDue(StagingBucketResource::capture(
                                &proof,
                                PgId::new(topology().bucket_pg_for(&proof.bucket)),
                            ))
                        } else {
                            ResourceResponsibility::Live(StagingBucketResource::capture(
                                &proof,
                                PgId::new(topology().bucket_pg_for(&proof.bucket)),
                            ))
                        }
                    );
                }
            );
            assert_eq!(after, expected, "frontend scope changed terminal custody");
            if fault == "publish" {
                let (parked, handle, applied_index) = parked_after_admission
                    .expect("parked custody must outlive the introduction's route admission");
                assert_eq!(parked.observation().prefix.applied_log_index, applied_index);
                let fresh = handle.admit_current_route().unwrap();
                parked.require_resume_admission(&fresh).unwrap();
                let foreign =
                    crate::StorageClusterRouteHandle::from_authorized_cluster(handle.current());
                let crossed = foreign.admit_current_route().unwrap();
                assert!(parked
                    .require_resume_admission(&crossed)
                    .unwrap_err()
                    .to_string()
                    .contains("original route admission domain and generation"));
                drop(fresh);
                drop(crossed);
                let (done, barrier_done) = std::sync::mpsc::sync_channel(1);
                let publishing = handle.clone();
                let barrier = std::thread::spawn(move || {
                    publishing.test_run_parked_append_admission_barrier();
                    let _ = done.send(());
                });
                if let Err(error) = barrier_done.recv_timeout(Duration::from_secs(5)) {
                    drop(parked);
                    barrier.join().unwrap();
                    panic!("parked custody blocked admission drain: {error}");
                }
                barrier.join().unwrap();
                let replaced = handle.admit_current_route().unwrap();
                assert!(parked
                    .require_resume_admission(&replaced)
                    .unwrap_err()
                    .to_string()
                    .contains("original route admission domain and generation"));
                reject_embedded_file_participant(target.clone(), tls, embedded_file.unwrap());
            } else {
                assert!(parked_after_admission.is_none());
            }
        }
    }
}

#[test]
fn staging_stream_introduction_files_embedded_through_append_and_successor() {
    embedded_append(0, None);
}

#[test]
fn staging_stream_introduction_append_contender_reinspects_without_releasing_session_custody() {
    for relationship in [1, 2, 3, 4, 5] {
        embedded_append(relationship, None);
    }
}

#[test]
fn staging_stream_introduction_append_contender_retries_and_rejects_damaged_custody() {
    for fault in ["application", "retirement", "custody"] {
        embedded_append(1, Some(fault));
    }
}

fn embedded_append(relationship: u8, fault: Option<&str>) {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let _clock = crate::clock::test_time_override_guard(crate::clock::current_time_millis());
        let i = encrypted_with_endpoints(target, []);
        seed(&i);
        // Independent waiting upload is established before admission/capture,
        // never by mutating metadata underneath the held append section.
        let independent_upload = if relationship >= 4 {
            let request = crate::CreateMultipartUploadReq {
                upload_id: crate::tests::multipart_upload_id("independent-append-waiter"),
                bucket: i.request.bucket.clone(),
                key: i.request.key.clone(),
                tags: None,
                metadata_blob: Default::default(),
                system_metadata_blob: Default::default(),
                initiator: crate::OwnerIdentity::from_principal("waiting-owner"),
                owner: crate::OwnerIdentity::from_principal("waiting-owner"),
                acl_grants: Default::default(),
                public_read: false,
                object_lock: Default::default(),
                checksum: None,
                encryption: i.request.encryption.clone(),
            };
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(i.f.context.id().pg_id().get()).unwrap();
                pg.create_multipart_upload(&request).unwrap();
                pg.refresh_metadata_command_state_digest().unwrap();
                pg.recover_complete_command_state(
                    PgStoreRecoveryContext::for_node(NodeId::new(member)),
                    &topology(),
                )
                .unwrap();
            }
            Some(with_pg(&i, |pg| {
                pg.get_multipart_upload(&request.upload_id).unwrap()
            }))
        } else {
            None
        };
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let id = i.f.context.id();
            let route = admission
                .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let (introduced, ()) = section
                .prepare_request_stream_introduction_if(scope, Some(50_000), |snapshot| {
                    use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot;
                    match snapshot {
                        StreamIntroductionRequestSnapshot::PutObject { current } => {
                            assert!(i.upload.is_none());
                            assert!(current.is_none());
                        }
                        StreamIntroductionRequestSnapshot::UploadPart {
                            upload,
                            part_number,
                        } => {
                            assert_eq!(Some(upload), i.upload.as_ref());
                            assert_eq!(upload.encryption, i.request.encryption);
                            let crate::StreamUploadTarget::UploadPart {
                                part_number: expected,
                                ..
                            } = i.request.target
                            else {
                                panic!("target")
                            };
                            assert_eq!(part_number, expected);
                        }
                    }
                    Ok::<_, &str>(())
                })
                .unwrap()
                .unwrap();
            let window = introduced
                .finish_embedded()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let first = owner(&i);
            let crypto = ciphertext(&i, &first);
            let shards = shards(&first, &crypto.storage_bytes);
            let (mut request, expected) = allocation_inputs(&i);
            request.segment_crc64 = crypto.storage_crc64;
            request.payload_crc64 = crypto.payload_crc64;
            let allocated = window
                .allocate_stream(&request, &expected)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut writer = allocated
                .into_stream_file_writer_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            drop(section);
            assert!(i
                .f
                .map
                .runtime_state()
                .metadata_command_pg_lock(id.pg_id())
                .try_lock()
                .is_some());
            for (index, bytes) in shards.iter().enumerate() {
                writer.write_embedded(index as u8, bytes).unwrap();
            }
            writer.persist_acknowledgements_embedded().unwrap();
            let ready = writer
                .into_acknowledged()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            require_payload(&i, &first, &crypto, &shards);
            let section = route.lock_until(deadline()).unwrap();
            let prepared = ready
                .prepare_append_embedded(&section)
                .unwrap_or_else(|e| panic!("{}", e.error()));
            let mut submission = prepared.into_submission();
            submission.install_embedded(&section).unwrap();
            // Eligibility inspection alone must not change accepted custody.
            let before_inspection = i.f.observe();
            let retained_owner = owner(&i);
            let retained_proofs = reservations(&i);
            with_pg(&i, |pg| {
                let changes = pg.conn.total_changes();
                let pending = crate::node_runtime::pg_store::CompletePendingRequest::new(
                    id.pg_id(),
                    id.cluster_epoch(),
                    &topology(),
                )
                .unwrap()
                .read_current_slot(pg, NodeId::new(4))
                .unwrap();
                let mut independent = i.proof.clone();
                independent.reservation_id.push_str("-independent-waiter");
                pending
                    .require_stream_introduction_contender(&independent)
                    .unwrap();
                assert_eq!(pg.conn.total_changes(), changes);
            });
            assert_eq!(i.f.observe(), before_inspection);
            assert_eq!(owner(&i), retained_owner);
            assert_eq!(reservations(&i), retained_proofs);
            require_payload(&i, &first, &crypto, &shards);
            if relationship != 0 {
                let mut waiting = i.request.clone();
                if relationship != 3 {
                    waiting.session_id =
                        crate::SessionId::new("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
                } else {
                    assert_eq!(waiting.session_id, i.request.session_id);
                }
                if relationship == 2 {
                    match &mut waiting.target {
                        crate::StreamUploadTarget::PutObject => {
                            waiting.key = (0..1000)
                                .map(|n| {
                                    crate::ObjectKey::new(format!("unrelated-waiter-{n}")).unwrap()
                                })
                                .find(|key| {
                                    key != &i.request.key
                                        && topology().object_pg_for(&waiting.bucket, key)
                                            == id.pg_id().get()
                                })
                                .expect("same-PG unrelated key");
                            assert_ne!(waiting.key, i.request.key);
                        }
                        crate::StreamUploadTarget::UploadPart { part_number, .. } => {
                            *part_number = if *part_number == 1 { 2 } else { 1 };
                            assert_ne!(waiting.target, i.request.target);
                        }
                    }
                }
                let mut expected_upload = i.upload.as_ref();
                if relationship == 4 || (relationship == 5 && i.upload.is_none()) {
                    let upload = independent_upload.as_ref().unwrap();
                    waiting.target = crate::StreamUploadTarget::UploadPart {
                        upload_id: upload.upload_id.clone(), part_number: 1,
                    };
                    expected_upload = Some(upload);
                    if let Some(original) = &i.upload {
                        assert_ne!(original.upload_id, upload.upload_id);
                        assert_eq!(original.key, upload.key);
                    }
                } else if relationship == 5 {
                    waiting.target = crate::StreamUploadTarget::PutObject;
                    expected_upload = None;
                }
                assert_eq!(
                    topology().object_pg_for(&waiting.bucket, &waiting.key),
                    id.pg_id().get()
                );
                let action = |scope: &mut crate::cluster::StreamIntroductionScope<'_>| {
                    let held = reservations(&i);
                    let drain = section
                        .inspect_request_stream_introduction_contender(scope)
                        .unwrap()
                        .into_drain()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let ready = if let Some(fault) = fault {
                        let point = if fault == "application" {
                            ("application", "after-commit")
                        } else { ("retirement", "before-delete") };
                        let failure = drain.test_finish(|phase, at| {
                            if (phase, at) == point {
                                Err(crate::StoreError::RouteCapabilitySubjectMismatch { operation: "injected append contender interruption" })
                            } else { Ok(()) }
                        }).err().expect("interrupted append contender");
                        assert!(failure.error().to_string().contains("injected append contender interruption"), "{}", failure.error());
                        assert_eq!(reservations(&i), held);
                        let failure = if fault == "custody" {
                            with_pg(&i, |pg| {
                                assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms + 1 WHERE window_index = 1", []).unwrap(), 1);
                            });
                            let damaged = i.f.observe();
                            let failure = failure.test_retry(|phase, _| {
                                assert!(!matches!(phase, "marker" | "application" | "release"));
                                Ok(())
                            }).err().expect("damaged retained custody must block retirement");
                            assert!(failure.error().to_string().contains("append retirement next window differs"), "{}", failure.error());
                            assert_eq!(i.f.observe(), damaged);
                            assert_eq!(reservations(&i), held);
                            with_pg(&i, |pg| {
                                assert_eq!(pg.conn.execute("UPDATE payload_staging_windows SET cutoff_ms = cutoff_ms - 1 WHERE window_index = 1", []).unwrap(), 1);
                            });
                            failure
                        } else { failure };
                        failure.test_retry(|phase, _| {
                            assert_ne!(phase, "marker", "confirmed publication repeated");
                            assert_ne!(phase, "release", "append must not release creation authority");
                            if fault != "application" { assert_ne!(phase, "application", "confirmed cohort repeated"); }
                            Ok(())
                        }).unwrap_or_else(|e| panic!("{}", e.error()))
                    } else {
                        drain.finish_embedded().unwrap_or_else(|e| panic!("{}", e.error()))
                    };
                    assert_eq!(reservations(&i), held);
                    let advanced = owner(&i);
                    assert_eq!(advanced.resources, retained_owner.resources);
                    assert_eq!(advanced.windows.len(), 2);
                    assert_eq!(advanced.references.len(), 1);
                    for member in 0..5 {
                        let node = i.f.node(NodeId::new(member));
                        let pg = node.get_pg(id.pg_id().get()).unwrap();
                        let snapshot = pg.command_build_snapshot().unwrap();
                        let replica_owner = sql::load(&pg.conn, id.pg_id(), &i.request.session_id)
                            .unwrap()
                            .unwrap();
                        assert_eq!(
                            replica_owner, advanced,
                            "complete retained owner on member {member}"
                        );
                        snapshot.finish().unwrap();
                        let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                        assert_eq!(segments.len(), 1);
                        assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                        assert_eq!(segments[0].segment_vid, first.windows[0].start);
                        for upload in [i.upload.as_ref(), independent_upload.as_ref()].into_iter().flatten() {
                            assert_eq!(&pg.get_multipart_upload(&upload.upload_id).unwrap(), upload);
                        }
                        if relationship == 3 {
                            assert!(pg.get_stream_upload(&waiting.session_id).is_ok());
                        } else {
                            assert!(pg.get_stream_upload(&waiting.session_id).is_err());
                        }
                    }
                    let before_capture = i.f.observe();
                    let before_proofs = reservations(&i);
                    let result = ready
                        .prepare_if(None, |snapshot| {
                            use crate::node_runtime::pg_store::StreamIntroductionRequestSnapshot;
                            match snapshot {
                                StreamIntroductionRequestSnapshot::PutObject { current } => {
                                    assert!(current.is_none())
                                }
                                StreamIntroductionRequestSnapshot::UploadPart {
                                    upload, part_number
                                } => {
                                    assert_eq!(Some(upload), expected_upload);
                                    let crate::StreamUploadTarget::UploadPart { part_number: expected, .. } = waiting.target else { panic!("waiting part") };
                                    assert_eq!(part_number, expected);
                                },
                            }
                            if relationship == 3 {
                                Ok(())
                            } else {
                                Err("waiting request declines")
                            }
                        });
                    if relationship == 3 {
                        let error = result.err().expect("occupied session must fail storage capture");
                        assert!(error.to_string().contains("fresh staging capture cannot adopt existing attempt responsibility"), "{error}");
                    } else {
                        assert!(matches!(result.unwrap(), Err("waiting request declines")));
                    }
                    assert_eq!(i.f.observe(), before_capture);
                    assert_eq!(reservations(&i), before_proofs);
                    assert_eq!(owner(&i), advanced);
                    assert!(section
                        .inspect_request_stream_introduction_contender(scope)
                        .is_err());
                    Ok::<(), String>(())
                };
                match waiting.target {
                    crate::StreamUploadTarget::PutObject => admission
                        .active_put_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap(),
                    crate::StreamUploadTarget::UploadPart { .. } => admission
                        .active_multipart_object_route(&waiting.bucket, &waiting.key)
                        .unwrap()
                        .with_stream_introduction_scope(&waiting, action)
                        .unwrap()
                        .unwrap(),
                }
                assert_eq!(reservations(&i), retained_proofs);
                require_payload(&i, &first, &crypto, &shards);
                return Ok(());
            }
            let mut publication = submission
                .into_publication()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            publication.publish_embedded(&section).unwrap();
            for member in [0, 4, 2, 3, 1] {
                publication
                    .apply_embedded(&section, NodeId::new(member))
                    .unwrap();
            }
            let mut terminal = publication
                .into_terminal()
                .unwrap_or_else(|e| panic!("{}", e.error()));
            terminal.retire_embedded(&section, deadline()).unwrap();
            let next = terminal
                .into_confirmed_window_embedded(&section, deadline(), |_| {})
                .unwrap_or_else(|e| panic!("{}", e.error()));
            assert_eq!(
                next.observation().prefix.applied_log_index,
                id.log_index().get() + 1
            );
            let advanced = owner(&i);
            assert_eq!(advanced.windows.len(), 2);
            assert_eq!(advanced.references.len(), 1);
            for member in 0..5 {
                let node = i.f.node(NodeId::new(member));
                let pg = node.get_pg(id.pg_id().get()).unwrap();
                let segments = pg.list_stream_segments(&i.request.session_id).unwrap();
                assert_eq!(segments.len(), 1);
                assert_eq!(segments[0].segment_crc64, crypto.storage_crc64);
                assert_eq!(segments[0].segment_vid, first.windows[0].start);
            }
            require_payload(&i, &first, &crypto, &shards);
            let state = i.f.observe();
            let proofs = reservations(&i);
            drop(next);
            assert_eq!(i.f.observe(), state);
            assert_eq!(reservations(&i), proofs);
            Ok(())
        })
        .unwrap()
        .unwrap();
    }
}

#[test]
fn staging_stream_introduction_files_wait_for_original_primary_release() {
    use std::sync::mpsc::{sync_channel, RecvTimeoutError};
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            published!(
                target.clone(),
                tls,
                |i, primary, route, session, p, before, held, proof| {
                    apply_all(&i, &mut p);
                    let mut terminal = p
                        .into_terminal()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    terminal.release_creation_proof().unwrap();
                    terminal.retire().unwrap();
                    let id = terminal.id();
                    let window = terminal
                        .into_confirmed_window()
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let allocated = window
                        .allocate_first_segment(4, 0, 0)
                        .unwrap_or_else(|e| panic!("{}", e.error()));
                    let history = allocated.test_binding_state();
                    let state = i.f.observe();
                    let (entered_tx, entered) = sync_channel(1);
                    let (resume_tx, resume) = sync_channel(1);
                    let resume = std::sync::Mutex::new(resume);
                    primary.server.test_before_window_release(Arc::new(move || {
                        entered_tx.send(()).unwrap();
                        resume
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(5))
                            .unwrap();
                    }));
                    std::thread::scope(|scope| {
                        let (done_tx, done) = sync_channel(1);
                        let monitor = scope.spawn(move || {
                            entered.recv_timeout(Duration::from_secs(5)).unwrap();
                            primary.server.test_require_window_primary_held(id.pg_id());
                            assert!(matches!(
                                done.recv_timeout(Duration::from_millis(50)),
                                Err(RecvTimeoutError::Timeout)
                            ));
                            resume_tx.send(()).unwrap();
                            done.recv_timeout(Duration::from_secs(5)).unwrap();
                        });
                        let writer = allocated
                            .into_file_dispatch()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        done_tx.send(()).unwrap();
                        primary
                            .server
                            .test_require_window_primary_released(id.pg_id());
                        assert_eq!(writer.test_binding_state(), history);
                        drop(writer);
                        monitor.join().unwrap();
                    });
                    assert_eq!(i.f.observe(), state);
                    assert_retained(&i, &proof);
                }
            );
        }
    }
}

#[test]
fn staging_stream_introduction_finish_embedded_rejects_remote_cohort_before_installation() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        let i = fixture_with_remotes(target, [(0, false)]);
        seed(&i);
        let before = reservations(&i);
        let admission = i.f.handle.admit_current_route().unwrap();
        with_scope(&i, &admission, |scope| {
            let id = i.f.context.id();
            let route = admission
                .embedded_publication_route(NodeId::new(4), id.pg_id(), id.cluster_epoch())
                .unwrap();
            let section = route.lock_until(deadline()).unwrap();
            let precondition = match &i.upload {
                Some(upload) => CreateStreamUploadPrecondition::UploadPart {
                    expected_upload: upload,
                },
                None => CreateStreamUploadPrecondition::PutObject {
                    expected_current: None,
                },
            };
            let owner = section
                .prepare_request_stream_introduction(scope, &precondition, None)
                .unwrap();
            let state = i.f.observe();
            let held = reservations(&i);
            let failed = owner
                .test_finish(|_, _| panic!("remote cohort passed embedded preflight"))
                .err()
                .expect("unreachable embedded witness");
            assert!(failed
                .error()
                .to_string()
                .contains("stream introduction installation"));
            assert_eq!(i.f.observe(), state);
            assert_eq!(reservations(&i), held);
            drop(failed);
            assert_eq!(i.f.observe(), state);
            Ok(())
        })
        .unwrap()
        .unwrap();
        assert_eq!(
            reservations(&i),
            before,
            "definitively unaccepted creation proof leaked"
        );
    }
}

#[test]
fn staging_stream_introduction_files_failed_release_or_expiry_preserves_custody() {
    for target in [StagingTarget::StreamPut, multipart_target()] {
        for tls in [false, true] {
            for failure in ["expired", "closed", "rejected release", "malformed release"] {
                published!(
                    @fixture encrypted_fixture(target.clone(), tls),
                    |i, primary, route, session, p, before, held, proof| {
                        apply_all(&i, &mut p);
                        let mut terminal = p
                            .into_terminal()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        terminal.release_creation_proof().unwrap();
                        terminal.retire().unwrap();
                        let bounds = terminal.test_bounds();
                        let window = terminal
                            .into_confirmed_window()
                            .unwrap_or_else(|e| panic!("{}", e.error()));
                        let retained = owner(&i);
                        let crypto = ciphertext(&i, &retained);
                        let prepared = window
                            .prepare_and_allocate_first_segment(4, |_| {
                                Ok::<_, std::convert::Infallible>((
                                    crypto.storage_bytes.clone(),
                                    crypto.payload_crc64,
                                ))
                            })
                            .unwrap_or_else(|e| panic!("{}", e.into_parts().0.error()));
                        let allocated = prepared.test_allocation();
                        let id = allocated.id();
                        let history = allocated.test_binding_state();
                        let calls = Arc::new(AtomicUsize::new(0));
                        let count = Arc::clone(&calls);
                        primary.server.set_response_frame_test_hook(Arc::new(move |kind, frame| {
                        if kind == Kind::MetadataCommandPgLockRelease {
                            count.fetch_add(1, Ordering::SeqCst);
                            frame.payload = if failure == "malformed release" {
                                rpc::encode_storage_rpc_success_response(b"invalid release acknowledgement")
                            } else {
                                rpc::encode_storage_rpc_error_response(&rpc::StorageRpcErrorResponse {
                                    code: rpc::StorageRpcErrorCode::MetadataCommandContention,
                                    message: "release not confirmed".into(),
                                }).unwrap()
                            };
                        }
                    }));
                        let state = i.f.observe();
                        let proofs = reservations(&i);
                        if failure == "closed" {
                            session.test_close_primary_section();
                        }
                        let _clock = (failure == "expired")
                            .then(|| crate::clock::test_time_override_guard(bounds.1));
                        let failed = prepared
                            .into_file_dispatch()
                            .err()
                            .expect("no writer after failed release");
                        let (allocation, bytes) = failed.test_custody();
                        assert_eq!(allocation.id(), id);
                        assert_eq!(allocation.test_binding_state(), history);
                        assert_eq!(bytes, crypto.storage_bytes);
                        assert_eq!(
                            calls.load(Ordering::SeqCst),
                            usize::from(failure.contains("release"))
                        );
                        require_no_payload(&i, &retained);
                        drop(failed);
                        assert_eq!(i.f.observe(), state);
                        assert_eq!(reservations(&i), proofs);
                        assert_retained(&i, &proof);
                    }
                );
            }
        }
    }
}
