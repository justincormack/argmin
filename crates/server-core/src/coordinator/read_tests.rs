// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::payload::max_stored_segment_size;
use super::test_helpers;
use super::test_support::*;
use super::*;
use crate::error::{ExecutionCause, UnconditionalCause};
use ec::EcConfig;
use std::sync::{Arc, Barrier};
use std::thread;
use storage::test_support::{
    StorageClusterFailureTestSupport as _, StorageClusterPayloadTestSupport as _,
    StorageClusterSchedulingTestSupport as _, StorageClusterStreamSessionTestSupport as _,
};

#[test]
fn stream_put_get_object_readable() {
    // Stream-finalized objects use object segments for shard data.
    // GET reads from object_segments to reconstruct the object.
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"hello")
        .unwrap();
    let crc = checksum::crc64::checksum(b"hello");
    let metadata = MetadataBlob::new();
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: crc,
            total_size: 5,
            metadata_blob: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let payload = coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            VersionId::Null,
        )
        .unwrap();
    assert_eq!(payload.segment_count(), 1);
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_is_fully_present(&payload)
        .unwrap());
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_places_each_shard_on_a_distinct_node(&payload)
        .unwrap());

    let head = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(head.size, 5);

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"hello");
    assert_eq!(result.size, 5);
}

#[test]
fn get_object_payload_route_error_does_not_become_object_not_found() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"route error must not look missing",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, put.version_id)
        .unwrap();
    coord
        .storage_node()
        .test_inject_object_payload_first_segment_unknown_data_pg(&payload)
        .unwrap();

    let err = match coord.get_object(&GetObjectRequest {
        sse_customer: None,
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        cond: NO_READ,
    }) {
        Ok(result) => result.body.read_all().unwrap_err(),
        Err(err) => err,
    };

    assert!(
        matches!(
            err,
            ServerError::ObjectRead(ref failure)
                if failure.diagnostic_cause_label() == "store_topology_failure"
        ),
        "expected bounded route diagnostic rather than object absence, got {err:?}"
    );
}

#[test]
fn failed_stream_put_append_commit_cleans_placed_shards() {
    let _serial = STREAM_APPEND_TEST_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let hook_storage = Arc::clone(&coord.storage_node());
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_session_id = session_id.clone();
    let _guard = coord.install_stream_append_test_hooks(StreamAppendTestHooks {
        target: Some((session_id.as_str().to_owned(), 0)),
        after_prepare: Some(Arc::new(move || {
            hook_storage
                .test_abort_stream_upload_session(&hook_bucket, &hook_key, &hook_session_id)
                .unwrap();
        })),
    });

    let err = coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"orphan-me")
        .unwrap_err();
    assert!(
        matches!(
            err,
            ServerError::StreamUpload(ref error)
                if error.kind() == storage::StreamUploadFailureKind::SessionNotFound
        ),
        "expected missing stream session after hook abort, got {err:?}"
    );
}

#[test]
fn prepared_stream_put_abort_reports_unconfirmed_file_cleanup() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let _stream_serial = STREAM_APPEND_TEST_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let cleanup_failure = coord
        .storage_node()
        .test_fail_placed_payload_shard_cleanup();
    let hook_storage = Arc::clone(&coord.storage_node());
    let hook_bucket = bucket.clone();
    let hook_key = key.clone();
    let hook_session_id = session_id.clone();
    let _stream_guard = coord.install_stream_append_test_hooks(StreamAppendTestHooks {
        target: Some((session_id.as_str().to_owned(), 0)),
        after_prepare: Some(Arc::new(move || {
            let error = hook_storage
                .test_abort_stream_upload_session(&hook_bucket, &hook_key, &hook_session_id)
                .expect_err("abort cannot report success while a file participant failed");
            assert_eq!(
                error.kind(),
                storage::StreamUploadFailureKind::InternalError
            );
            assert_eq!(error.diagnostic_cause_label(), "store_io_failure");
        })),
    });

    let _trace = observability::AttachedTrace::new(observability::TraceContext::new_request());
    let err = coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"orphan-me")
        .unwrap_err();
    assert!(
        matches!(
            err,
            ServerError::StreamUpload(ref error)
                if error.kind() == storage::StreamUploadFailureKind::SessionNotFound
        ),
        "the acknowledgement primary is also the file node and must reject the aborted write: {err:?}"
    );

    assert!(
        cleanup_failure.invocation_count() > 0,
        "placed shard cleanup failure should emit typed cleanup context"
    );
}

#[test]
fn stream_put_abort_ack_cleanup_failure_traces_after_placed_cleanup() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let dir = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(dir.path(), 4);
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"cleanup-me")
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_stream_upload_payload(&bucket, &key, &session_id)
        .unwrap();
    assert!(coord
        .storage_node()
        .test_stream_upload_payload_snapshot_is_fully_present(&payload)
        .unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    let cleanup = coord
        .retained_stream_upload_cleanup(&admission, &bucket, &key)
        .unwrap();
    drop(admission);
    let cleanup_failure = coord.storage_node().test_fail_payload_ack_cleanup();

    let _trace = observability::AttachedTrace::new(observability::TraceContext::new_request());
    let error = coord
        .abort_stream_put("bucket", "key", &session_id)
        .expect_err("unconfirmed acknowledgement cleanup must not report success");
    assert!(
        matches!(
            error,
            ServerError::StreamUpload(ref failure)
                if failure.kind() == storage::StreamUploadFailureKind::InternalError
                    && failure.diagnostic_cause_label() == "store_io_failure"
        ),
        "preserve the cleanup failure: {error:?}"
    );

    assert!(
        cleanup_failure.invocation_count() > 0,
        "ack cleanup failure should emit typed cleanup context"
    );
    assert!(!coord
        .storage_node()
        .test_stream_upload_payload_snapshot_is_fully_absent(&payload)
        .unwrap());
    drop(cleanup_failure);
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &session_id)
        .unwrap();
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &session_id)
        .unwrap();
    assert!(coord
        .storage_node()
        .test_stream_upload_payload_snapshot_is_fully_absent(&payload)
        .unwrap());
}

#[test]
fn stream_put_abort_cleans_segment_committed_during_abort_window() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let _stream_serial = STREAM_APPEND_TEST_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let segment_index = 0;
    let abort_reached_storage = Arc::new(Barrier::new(2));
    let allow_abort_storage = Arc::new(Barrier::new(2));
    let abort_reached_storage_hook = Arc::clone(&abort_reached_storage);
    let allow_abort_storage_hook = Arc::clone(&allow_abort_storage);
    let _guard = coord
        .storage_node()
        .test_install_before_stream_abort_storage_hook(Arc::new(move || {
            abort_reached_storage_hook.wait();
            allow_abort_storage_hook.wait();
        }));

    let staged_payload = thread::scope(|scope| {
        let abort = scope.spawn(|| coord.abort_stream_put("bucket", "key", &session_id));
        abort_reached_storage.wait();
        coord
            .append_plaintext_stream_segment_for_test(
                "bucket",
                "key",
                &session_id,
                segment_index,
                b"race-data",
            )
            .unwrap();
        let staged_payload = coord
            .storage_node()
            .test_capture_stream_upload_payload(&bucket, &key, &session_id)
            .unwrap();
        assert_eq!(staged_payload.segment_count(), 1);
        assert!(coord
            .storage_node()
            .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
            .unwrap());
        allow_abort_storage.wait();
        abort.join().unwrap().unwrap();
        staged_payload
    });
    assert!(coord
        .storage_node()
        .test_stream_upload_payload_snapshot_is_fully_absent(&staged_payload)
        .unwrap());
}

#[test]
fn stream_put_get_multi_segment() {
    // Stream-put with multiple segments: GET reconstructs all segments.
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"aaaa")
        .unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 1, b"bbbb")
        .unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 2, b"cc")
        .unwrap();

    let full_data = b"aaaabbbbcc";
    let crc = checksum::crc64::checksum(full_data);
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: crc,
            total_size: 10,
            metadata_blob: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), full_data);
    assert_eq!(result.size, 10);
}

#[test]
fn segment_list_reader_next_chunk_moves_whole_loaded_segment() {
    let dir = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(dir.path(), &[0]);
    let ec_shape = storage_cluster.default_payload_ec_shape();
    let runtime = ReadRuntime {
        storage: super::read_core::ReadStorage::Cluster(storage_cluster),
        payload_buffer_pool: PayloadBufferPool::new(ec_shape),
        sse_c_validator: None,
        managed_key_provider: None,
    };

    let data = vec![1u8, 2, 3, 4];
    let ptr = data.as_ptr();
    let len = data.len();
    let mut reader = SegmentListReader::test_loaded_segment(
        runtime,
        "bucket".to_string(),
        "key".to_string(),
        data,
    );

    let metrics_before = observability::metrics_snapshot();
    let chunk = reader.next_chunk(len).unwrap().unwrap();
    assert_eq!(chunk.as_ref(), [1u8, 2, 3, 4]);
    assert_eq!(chunk.as_ref().as_ptr(), ptr);
    assert!(reader.test_loaded_segment_is_none());
    assert!(reader.next_chunk(len).unwrap().is_none());
    assert_eq!(
        observability::metrics_snapshot().payload_read_logical_bytes_total,
        metrics_before.payload_read_logical_bytes_total + u64::try_from(len).unwrap()
    );
}

#[test]
fn healthy_get_object_streaming_does_not_use_reconstruction_buffer_pool() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let data = vec![7u8; INTERNAL_SEGMENT_SIZE];
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, &data)
        .unwrap();
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: checksum::crc64::checksum(&data),
            total_size: data.len() as u64,
            metadata_blob: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    assert_eq!(coord.payload_buffer_pool.allocation_count(), 0);

    let metrics_before = observability::metrics_snapshot();
    let first = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(first.body.read_all().unwrap(), data);
    assert_eq!(coord.payload_buffer_pool.allocation_count(), 0);
    let metrics_after_first = observability::metrics_snapshot();
    assert_eq!(
        metrics_after_first.payload_read_buffer_checkouts_total,
        metrics_before.payload_read_buffer_checkouts_total
    );
    assert_eq!(
        metrics_after_first.payload_read_buffer_allocations_total,
        metrics_before.payload_read_buffer_allocations_total
    );

    let second = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(second.body.read_all().unwrap(), data);
    assert_eq!(coord.payload_buffer_pool.allocation_count(), 0);
    let metrics_after_second = observability::metrics_snapshot();
    assert_eq!(
        metrics_after_second.payload_read_buffer_checkouts_total,
        metrics_after_first.payload_read_buffer_checkouts_total
    );
    assert_eq!(
        metrics_after_second.payload_read_buffer_allocations_total,
        metrics_after_first.payload_read_buffer_allocations_total
    );
}

#[test]
fn stream_put_range_read() {
    // Range reads on stream-put objects work correctly.
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"AAAA")
        .unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 1, b"BBBB")
        .unwrap();

    let full_data = b"AAAABBBB";
    let crc = checksum::crc64::checksum(full_data);
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: crc,
            total_size: 8,
            metadata_blob: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let r1 = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 0, end: 3 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(r1.body.read_all().unwrap(), b"AAAA");

    let r2 = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 2, end: 5 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(r2.body.read_all().unwrap(), b"AABB");

    let r3 = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 4, end: 7 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(r3.body.read_all().unwrap(), b"BBBB");

    let r4 = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Suffix { length: 3 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(r4.body.read_all().unwrap(), b"BBB");
}

#[test]
fn buffered_put_single_segment_skips_stream_session_rows() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let result = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"tiny-data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            result.version_id,
        )
        .unwrap();
    assert_eq!(payload.segment_count(), 1);
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_uses_transient_direct_put_layout(&payload)
        .unwrap());
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_is_fully_present(&payload)
        .unwrap());
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_places_each_shard_on_a_distinct_node(&payload)
        .unwrap());
    assert_eq!(
        storage::test_support::stream_upload_session_count(&coord.storage_node()).unwrap(),
        0
    );

    let get = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(get.body.read_all().unwrap(), b"tiny-data");
}

#[test]
fn failed_buffered_put_before_storage_mutation_allows_followup_put() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let oversized_value = "x".repeat(u16::MAX as usize + 1);
    let oversized_metadata =
        MetadataBlob::from_headers(&[("x-amz-meta-too-large", oversized_value.as_str())]).unwrap();
    let authorized = coord
        .authorize_put_object_write(&AuthorizePutObjectRequest {
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: Ok(crate::coordinator::WriteObjectLock::Other(
                ObjectLockState::default(),
            )),
            tags: None,
            encryption: WriteEncryptionRequest::none(),
        })
        .unwrap();
    let reserved_snapshot_loads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reserved_snapshot_loads_for_hook = Arc::clone(&reserved_snapshot_loads);
    let _reservation_guard =
        coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
            bucket: Some("bucket".to_string()),
            after_loaded: Some(Arc::new(move || {
                reserved_snapshot_loads_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })),
            ..BucketWriteHandleTestHooks::default()
        });
    let err = coord
        .put_object_from_authorized_write(
            &AuthorizedPutObjectCommitRequest {
                data: b"tiny-data",
                metadata: &oversized_metadata,
                system_metadata: &SystemMetadata::EMPTY,
                cond: &WriteCondition::default(),
            },
            &authorized,
        )
        .unwrap_err();
    assert!(
        matches!(err, ServerError::MetadataBlobError { .. }),
        "expected metadata serialization failure, got {err:?}"
    );
    assert_eq!(
        reserved_snapshot_loads.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "metadata serialization failure must precede the first durable storage mutation"
    );

    let result = coord
        .put_object_from_authorized_write(
            &AuthorizedPutObjectCommitRequest {
                data: b"tiny-data",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                cond: &WriteCondition::default(),
            },
            &authorized,
        )
        .unwrap();
    assert_eq!(
        reserved_snapshot_loads.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "successful buffered PUT must traverse the reserved bucket-write snapshot path"
    );
    let get = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                Some(result.version_id),
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(get.body.read_all().unwrap(), b"tiny-data");
}

#[test]
fn buffered_put_post_publish_error_keeps_committed_shards() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let _guard = coord
        .storage_node()
        .test_install_direct_put_post_publish_error(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            "post-publish direct put test failure".to_string(),
        );

    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "crossed-key",
                test_requester(),
                None,
            ),
            data: b"crossed-key-must-not-trigger",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .expect("subject-bound post-publish fault must ignore another key");

    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"committed-despite-error",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            ServerError::Execution(ref failure)
                if failure.cause() == ExecutionCause::Common(UnconditionalCause::InternalFailure)
                    && failure.storage_cause() == storage::StorageExecutionCause::Unclassified
                    && failure.publication_knowledge() == storage::PutPublicationKnowledge::Unspecified
                    && failure.legacy_disposition() == crate::error::LegacyExecutionDisposition::InternalFailure
                    && failure.diagnostic_cause_label() == "invalid_request"
                    && failure.diagnostic_cause_chain().contains(">direct_put>")
        ),
        "expected opaque injected post-publish failure, got {err:?}"
    );

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    assert_eq!(payload.segment_count(), 1);
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_uses_transient_direct_put_layout(&payload)
        .unwrap());
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_is_fully_present(&payload)
        .unwrap());

    let get = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(get.body.read_all().unwrap(), b"committed-despite-error");
}

#[test]
fn buffered_put_exact_segment_skips_stream_session_rows() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let data = vec![0xAB; INTERNAL_SEGMENT_SIZE];
    let result = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "exact", test_requester(), None),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("exact"),
            result.version_id,
        )
        .unwrap();
    let layout = payload.layout();
    assert_eq!(layout.len(), 1);
    assert_eq!(layout[0].size, INTERNAL_SEGMENT_SIZE as u64);
    assert_eq!(
        storage::test_support::stream_upload_session_count(&coord.storage_node()).unwrap(),
        0
    );
}

#[test]
fn encode_parity_scratch_covers_largest_supported_segment_profile() {
    let ec_config = EcConfig::default();
    let k = ec_config.data_shards() as usize;
    let m = ec_config.parity_shards() as usize;
    let padded = max_stored_segment_size().div_ceil(k) * k;
    let expected = (padded / k) * m;
    assert_eq!(
        encode_parity_scratch_len(storage::EcShape {
            k: ec_config.data_shards(),
            m: ec_config.parity_shards(),
        }),
        expected
    );
}

#[test]
fn buffered_put_writes_object_segments() {
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let data = vec![0x5A; (INTERNAL_SEGMENT_SIZE * 2) + 123];
    let result = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    {
        let payload = coord
            .storage_node()
            .test_capture_object_payload(
                &trusted_bucket_name("bucket"),
                &trusted_object_key("key"),
                result.version_id,
            )
            .unwrap();
        let layout = payload.layout();
        assert_eq!(layout.len(), 3);
        assert_eq!(layout[0].segment_index, 0);
        assert_eq!(layout[0].size, INTERNAL_SEGMENT_SIZE as u64);
        assert_eq!(layout[1].segment_index, 1);
        assert_eq!(layout[1].size, INTERNAL_SEGMENT_SIZE as u64);
        assert_eq!(layout[2].segment_index, 2);
        assert_eq!(layout[2].size, 123);
        assert_eq!(
            storage::test_support::stream_upload_session_count(&coord.storage_node()).unwrap(),
            0
        );
    }

    let get = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(get.body.read_all().unwrap(), data);
}

#[test]
fn stream_put_zero_byte_get() {
    // Zero-byte stream-put objects are readable.
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "empty").unwrap();
    let crc = checksum::crc64::checksum(b"");
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "empty", test_requester()),
            session_id: &session_id,
            crc64: crc,
            total_size: 0,
            metadata_blob: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "empty",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"");
    assert_eq!(result.size, 0);
}

#[test]
fn stream_put_get_object_part() {
    // partNumber=1 on stream-put objects returns the full body.
    let dir = test_util::tempdir();
    let coord = setup_coordinator(dir.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"partdata")
        .unwrap();
    let crc = checksum::crc64::checksum(b"partdata");
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: crc,
            total_size: 8,
            metadata_blob: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let result = coord
        .get_object_part(&GetObjectPartRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            part_number: 1,
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"partdata");
    assert_eq!(result.part_size, 8);
}

mod read_lifecycle {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    const BUCKET: &str = "read-lifecycle";
    const KEY: &str = "empty";
    const OWNER: &str = "111122223333";
    const REPLACEMENT: &str = "444455556666";

    fn create_bucket(coord: &Coordinator, owner: &str, rule: Option<&str>) {
        coord
            .create_bucket(&CreateBucketRequest {
                name: trusted_bucket_name(BUCKET),
                requester: test_helpers::requester(owner),
                namespace: BucketNamespace::Global,
                acl: CreateBucketAcl::DefaultPrivate,
                ownership: BucketObjectOwnership::BucketOwnerEnforced,
                object_lock_enabled: false,
            })
            .unwrap();
        if let Some(id) = rule {
            let xml = format!(
                "<LifecycleConfiguration><Rule><ID>{id}</ID><Filter><Prefix/></Filter>\
                 <Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"
            );
            put_bucket_lifecycle_test(coord, BUCKET, &xml, test_helpers::requester(owner), None)
                .unwrap();
        }
    }

    fn put_empty(coord: &Coordinator) -> PutObjectResult {
        coord
            .put_object(&PutObjectRequest {
                object: object_request(BUCKET, KEY, test_helpers::requester(OWNER)),
                data: b"",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            })
            .unwrap()
    }

    fn object(version: Option<VersionId>) -> ObjectVersionRequest<'static> {
        object_version_request_with_expected_owner(
            BUCKET,
            KEY,
            version,
            test_helpers::requester(OWNER),
            Some(OWNER),
        )
    }

    #[derive(Clone, Copy, Debug)]
    enum Read {
        Get,
        Range,
        Part,
        Head,
        HeadPart,
    }

    impl Read {
        fn expiration(
            self,
            coord: &Coordinator,
        ) -> Result<Option<LifecycleExpirationHeader>, ServerError> {
            let full = GetObjectRequest {
                object: object(None),
                cond: NO_READ,
                sse_customer: None,
            };
            let part = GetObjectPartRequest {
                object: object(None),
                part_number: 1,
                cond: NO_READ,
                sse_customer: None,
            };
            Ok(match self {
                Self::Get => coord.get_object(&full)?.lifecycle_expiration,
                Self::Range => {
                    coord
                        .get_object_range(&GetObjectRangeRequest {
                            object: object(None),
                            range: crate::range::ByteRange::Suffix { length: 1 },
                            cond: NO_READ,
                            sse_customer: None,
                        })?
                        .lifecycle_expiration
                }
                Self::Part => coord.get_object_part(&part)?.lifecycle_expiration,
                Self::Head => coord.head_object(&full)?.lifecycle_expiration,
                Self::HeadPart => coord.head_object_part(&part)?.lifecycle_expiration,
            })
        }
    }

    fn assert_snapshot_survives_delete(recreate: bool) {
        let _serial = RECLAMATION_TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let dir = test_util::tempdir();
        let coord = Arc::new(setup_coordinator_without_lifecycle_sweeper(dir.path()));
        for read in [
            Read::Get,
            Read::Range,
            Read::Part,
            Read::Head,
            Read::HeadPart,
        ] {
            create_bucket(&coord, OWNER, Some("original"));
            let expected = put_empty(&coord).lifecycle_expiration.unwrap();
            assert_eq!(expected.rule_id.as_deref(), Some("original"));
            // The empty payload does not keep the bucket alive. Delete it after
            // authorization but before the response metadata is assembled.
            let fired = Arc::new(AtomicBool::new(false));
            let hook_fired = Arc::clone(&fired);
            let writer = Arc::clone(&coord);
            let hook = install_reclamation_test_hooks(ReclamationTestHooks {
                target: Some((BUCKET.to_owned(), KEY.to_owned())),
                after_object_read_handoff: Some(Arc::new(move || {
                    assert!(!hook_fired.swap(true, Ordering::SeqCst));
                    writer
                        .delete_object(&delete_object_request(
                            BUCKET,
                            KEY,
                            None,
                            test_helpers::requester(OWNER),
                            false,
                            &crate::conditional::DeleteCondition::None,
                        ))
                        .unwrap();
                    writer
                        .delete_bucket(&bucket_request_with_expected_owner(
                            BUCKET,
                            test_helpers::requester(OWNER),
                            None,
                        ))
                        .unwrap();
                    wait_until_bucket_gone(&writer, BUCKET);
                    if recreate {
                        create_bucket(&writer, REPLACEMENT, Some("replacement"));
                    }
                })),
                ..ReclamationTestHooks::default()
            });
            let result = read.expiration(&coord);
            drop(hook);
            assert!(
                fired.load(Ordering::SeqCst),
                "{read:?} missed the snapshot hook"
            );
            assert_eq!(result.unwrap(), Some(expected), "{read:?}");
            if recreate {
                coord
                    .delete_bucket(&bucket_request_with_expected_owner(
                        BUCKET,
                        test_helpers::requester(REPLACEMENT),
                        None,
                    ))
                    .unwrap();
                wait_until_bucket_gone(&coord, BUCKET);
            }
        }
    }

    #[test]
    fn lifecycle_view_preserves_unconfigured_bucket_fast_path() {
        let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let dir = test_util::tempdir();
        let coord = setup_coordinator_without_lifecycle_sweeper(dir.path());
        create_bucket(&coord, OWNER, None);
        put_empty(&coord);
        assert_eq!(Read::Get.expiration(&coord).unwrap(), None);

        let fast_hit = Arc::new(AtomicBool::new(false));
        let fast_hit_hook = Arc::clone(&fast_hit);
        let guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
            bucket: Some(BUCKET.to_owned()),
            before_storage_load: Some(Arc::new(|| panic!("unexpected bucket storage load"))),
            after_policy_fast_path_hit: Some(Arc::new(move || {
                fast_hit_hook.store(true, Ordering::SeqCst);
            })),
        });
        for read in [
            Read::Get,
            Read::Range,
            Read::Part,
            Read::Head,
            Read::HeadPart,
        ] {
            assert_eq!(read.expiration(&coord).unwrap(), None);
        }
        assert!(fast_hit.load(Ordering::SeqCst));
        drop(guard);

        let xml = "<LifecycleConfiguration><Rule><ID>configured</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
        put_bucket_lifecycle_test(&coord, BUCKET, xml, test_helpers::requester(OWNER), None)
            .unwrap();
        let expected = Read::Get.expiration(&coord).unwrap().unwrap();
        let loaded = Arc::new(AtomicBool::new(false));
        let loaded_hook = Arc::clone(&loaded);
        let guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
            bucket: Some(BUCKET.to_owned()),
            before_storage_load: Some(Arc::new(move || {
                loaded_hook.store(true, Ordering::SeqCst);
            })),
            after_policy_fast_path_hit: Some(Arc::new(|| {
                panic!("configured bucket used lifecycle-less fast path");
            })),
        });
        assert_eq!(Read::Head.expiration(&coord).unwrap(), Some(expected));
        assert!(loaded.load(Ordering::SeqCst));
        drop(guard);
    }

    #[test]
    fn expiration_survives_bucket_deletion() {
        assert_snapshot_survives_delete(false);
    }

    #[test]
    fn expiration_cannot_come_from_replacement_bucket() {
        assert_snapshot_survives_delete(true);
    }
}
