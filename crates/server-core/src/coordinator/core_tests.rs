// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use super::test_helpers::{self, UploadPartRequest};
use super::test_panic::SuppressExpectedTestPanic;
use super::test_support::*;
use super::test_topology::*;
use super::*;
use crate::conditional::{DeleteCondition, SpecificEtag, WriteCondition};
use crate::coordinator::bucket_handles::{BucketHandleLoader, BucketHandleRequest};
use crate::error::{ExecutionCause, UnconditionalCause};
use crate::sse::SSE_CUSTOMER_ALGORITHM;
use proptest::prelude::*;
use proptest::test_runner::Config as ProptestConfig;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use storage::test_support::{
    install_bucket_scoped_test_hooks, BucketScopedTestHooks, MetadataCommandApplyTestKind,
    TestRetainedReadPgMoveScenario,
};
use storage::test_support::{
    StorageClusterFailureTestSupport as _, StorageClusterLifecycleTestSupport as _,
    StorageClusterMetadataCommandTestSupport as _, StorageClusterObjectTestSupport as _,
    StorageClusterPayloadTestSupport as _, StorageClusterRouteHandleTestSupport as _,
    StorageClusterRouteMapTestSupport as _, StorageClusterRuntimeMapTopologyTestSupport as _,
    StorageClusterSchedulingTestSupport as _, StorageClusterStreamSessionTestSupport as _,
    StorageClusterTopologyTestSupport as _, StorageMaintenanceSweeperTestSupport as _,
    StorageShardRepairSweeperTestSupport as _, StorageStreamSessionSweeperTestSupport as _,
};
use storage::{
    RouteMapValidity, StorageCluster, StorageClusterRouteHandle, StorageClusterRuntimeMapHandle,
};

const TEST_EVENT_TIMEOUT: Duration = Duration::from_secs(2);
const BUCKET_FAST_PATH_WATCH_TEST_TIMEOUT: Duration = Duration::from_secs(10);

fn test_storage_route_handle(initial: Arc<StorageCluster>) -> StorageClusterRouteHandle {
    match StorageClusterRuntimeMapHandle::new(Arc::clone(&initial)) {
        Ok(runtime) => runtime.route_handle(),
        Err(storage::StorageClusterRuntimeMapRefreshError::StaticRouteAuthorityRefresh) => {
            StorageClusterRouteHandle::from_static_cluster(initial).unwrap()
        }
        Err(error) => panic!("invalid test storage cluster route authority: {error}"),
    }
}

fn test_dynamic_storage_route_handles(
    initial: Arc<StorageCluster>,
) -> (StorageClusterRuntimeMapHandle, StorageClusterRouteHandle) {
    let runtime = StorageClusterRuntimeMapHandle::new(initial).unwrap();
    let route = runtime.route_handle();
    (runtime, route)
}

#[test]
fn malformed_stored_tag_envelopes_fail_closed() {
    for xml in [
        "prefix<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></Tagging>",
        "<TaggingX><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></TaggingX>",
        "<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet><Unrelated/></Tagging>",
        "<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></Tagging>suffix",
    ] {
        assert!(matches!(
            Coordinator::parse_serialized_tag_set(xml),
            Err(ServerError::InternalError { .. })
        ));
    }
}

fn long_lived_test_route_map_validity() -> RouteMapValidity {
    RouteMapValidity::until_ms(storage::clock::current_time_millis().saturating_add(3_600_000))
        .unwrap()
}

fn make_dynamic_runtime_map_candidate(candidate: Arc<StorageCluster>) -> Arc<StorageCluster> {
    candidate
        .test_clone_with_dynamic_route_map_validity(long_lived_test_route_map_validity())
        .unwrap()
}

fn leave_published_versioning_command_pending(
    coord: &Coordinator,
    storage: &StorageCluster,
    bucket: &BucketName,
    requester: Requester,
) -> u64 {
    let fail_once = Arc::new(AtomicBool::new(true));
    let fail_once_for_hook = Arc::clone(&fail_once);
    let hook = storage.test_install_after_bucket_metadata_command_primary_apply_hook(
        bucket,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::PutBucketVersioning
                && fail_once_for_hook.swap(false, Ordering::SeqCst)
            {
                return Err(storage::test_support::injected_retryable_convergence_failure());
            }
            Ok(())
        }),
    );
    coord
        .put_bucket_versioning(&PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner(bucket.as_str(), requester, None),
            state: BucketVersioningState::Enabled,
        })
        .unwrap();
    drop(hook);
    assert!(!fail_once.load(Ordering::SeqCst));
    assert!(
        storage
            .test_observe_bucket_delete_progress(bucket)
            .unwrap()
            .has_pending_metadata_command,
        "published versioning command should remain available for request adoption"
    );
    let info = storage.head_bucket_info(bucket).unwrap();
    assert_eq!(info.versioning, BucketVersioningState::Enabled);
    info.bucket_execution_generation
}

fn open_dynamic_test_storage_cluster(
    data_dir: &std::path::Path,
    pg_ids: &[u32],
) -> Arc<StorageCluster> {
    make_dynamic_runtime_map_candidate(open_test_storage_cluster(data_dir, pg_ids))
}

#[derive(Debug, PartialEq, Eq)]
enum LockWaitEvent {
    Progress,
    UnexpectedStorageLoad,
    CompletedEarly,
}

fn setup_direct_coordinator_with_storage_cluster(
    storage_cluster: Arc<StorageCluster>,
) -> Coordinator {
    Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        test_storage_route_handle(storage_cluster),
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::all(),
    )
    .unwrap()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationFailureOperation {
    CreateBucket,
    PutBucketVersioning,
    PutBucketAcl,
    PutBucketAbac,
    PutBucketLifecycle,
    DirectPut,
    FinalizeStreamPut,
}

impl PublicationFailureOperation {
    const ALL: [Self; 7] = [
        Self::CreateBucket,
        Self::PutBucketVersioning,
        Self::PutBucketAcl,
        Self::PutBucketAbac,
        Self::PutBucketLifecycle,
        Self::DirectPut,
        Self::FinalizeStreamPut,
    ];

    fn command_kind(self) -> MetadataCommandApplyTestKind {
        match self {
            Self::CreateBucket => MetadataCommandApplyTestKind::CreateBucket,
            Self::PutBucketVersioning => MetadataCommandApplyTestKind::PutBucketVersioning,
            Self::PutBucketAcl => MetadataCommandApplyTestKind::PutBucketAcl,
            Self::PutBucketAbac => MetadataCommandApplyTestKind::PutBucketProperty,
            Self::PutBucketLifecycle => MetadataCommandApplyTestKind::PutBucketSubresource,
            Self::DirectPut | Self::FinalizeStreamPut => {
                MetadataCommandApplyTestKind::CommitDirectPutObject
            }
        }
    }

    fn is_object_operation(self) -> bool {
        matches!(self, Self::DirectPut | Self::FinalizeStreamPut)
    }

    fn index(self) -> usize {
        Self::ALL
            .iter()
            .position(|operation| *operation == self)
            .expect("publication operation belongs to ALL")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PublicationFailureObservation {
    Bucket(Option<u64>),
    Versioning(BucketVersioningState),
    Acl(AclGrants),
    Abac(bool),
    Lifecycle(Option<String>),
    Object(Option<Vec<u8>>),
}

fn publication_failure_operation_order(order_keys: [u64; 7]) -> [PublicationFailureOperation; 7] {
    let mut operations = PublicationFailureOperation::ALL;
    operations.sort_by_key(|operation| (order_keys[operation.index()], operation.index()));
    operations
}

fn observe_publication_failure_operation(
    operation: PublicationFailureOperation,
    coord: &Coordinator,
    storage: &StorageCluster,
    bucket: &BucketName,
    key: &ObjectKey,
) -> PublicationFailureObservation {
    match operation {
        PublicationFailureOperation::CreateBucket => match storage.head_bucket_info(bucket) {
            Ok(info) => {
                PublicationFailureObservation::Bucket(Some(info.bucket_execution_generation))
            }
            Err(error)
                if matches!(
                    error.kind(),
                    storage::BucketSnapshotLoadFailureKind::BucketNotFound { .. }
                ) =>
            {
                PublicationFailureObservation::Bucket(None)
            }
            Err(error) => panic!("create-bucket publication observation failed: {error:?}"),
        },
        PublicationFailureOperation::PutBucketVersioning => {
            PublicationFailureObservation::Versioning(
                storage.head_bucket_info(bucket).unwrap().versioning,
            )
        }
        PublicationFailureOperation::PutBucketAcl => {
            PublicationFailureObservation::Acl(storage.head_bucket_info(bucket).unwrap().acl_grants)
        }
        PublicationFailureOperation::PutBucketAbac => PublicationFailureObservation::Abac(
            storage
                .head_bucket_info(bucket)
                .unwrap()
                .bucket_abac_enabled,
        ),
        PublicationFailureOperation::PutBucketLifecycle => {
            PublicationFailureObservation::Lifecycle(
                storage
                    .get_bucket_subresource(bucket, storage::OpaqueBucketSubresourceKind::Lifecycle)
                    .unwrap(),
            )
        }
        PublicationFailureOperation::DirectPut | PublicationFailureOperation::FinalizeStreamPut => {
            let request = GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    bucket.as_str(),
                    key.as_str(),
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            };
            let body = match coord.get_object(&request) {
                Ok(result) => Some(result.body.read_all().unwrap()),
                Err(ServerError::ObjectNotFound { .. }) => None,
                Err(error) => panic!("publication observation failed: {error:?}"),
            };
            PublicationFailureObservation::Object(body)
        }
    }
}

fn execute_publication_failure_operation(
    operation: PublicationFailureOperation,
    coord: &Coordinator,
    bucket: &BucketName,
    key: &ObjectKey,
    stream_session: Option<&SessionId>,
) -> Result<(), ServerError> {
    match operation {
        PublicationFailureOperation::CreateBucket => coord.create_bucket(&CreateBucketRequest {
            name: bucket.clone(),
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        }),
        PublicationFailureOperation::PutBucketVersioning => coord.put_bucket_versioning(
            &PutBucketVersioningRequest {
                bucket: bucket_request_with_expected_owner(
                    bucket.as_str(),
                    test_requester(),
                    None,
                ),
                state: BucketVersioningState::Enabled,
            },
        ),
        PublicationFailureOperation::PutBucketAcl => {
            coord.put_bucket_acl(&PutBucketAclRequest {
                bucket: bucket_request_with_expected_owner(
                    bucket.as_str(),
                    test_requester(),
                    None,
                ),
                acl: PutBucketAclInput::Canned(BucketAcl::PublicRead),
                policy_context: PutObjectPolicyContext::default()
                    .with_default_canned_acl(Some("public-read")),
            })
        }
        PublicationFailureOperation::PutBucketAbac => {
            coord.put_bucket_abac(&PutBucketAbacRequest {
                bucket: bucket_request_with_expected_owner(
                    bucket.as_str(),
                    test_requester(),
                    None,
                ),
                enabled: true,
            })
        }
        PublicationFailureOperation::PutBucketLifecycle => {
            coord.put_bucket_lifecycle(&PutBucketConfigRequest {
                bucket: bucket_request_with_expected_owner(
                    bucket.as_str(),
                    test_requester(),
                    None,
                ),
                config: "<LifecycleConfiguration><Rule><ID>publication-failure</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
            })
        }
        PublicationFailureOperation::DirectPut => test_helpers::put_object(
            coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(
                    bucket.as_str(),
                    key.as_str(),
                    test_requester(),
                    None,
                ),
                data: b"published-direct-put",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .map(|_| ()),
        PublicationFailureOperation::FinalizeStreamPut => {
            let session_id = stream_session.expect("stream operation has a prepared session");
            coord
                .finalize_stream_put(&FinalizeStreamPutRequest {
                    object: object_request(bucket.as_str(), key.as_str(), test_requester()),
                    session_id,
                    crc64: checksum::crc64::checksum(b"published-stream-put"),
                    total_size: b"published-stream-put".len() as u64,
                    metadata_blob: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    sse_customer: None,
                    tags: None,
                    cond: &WriteCondition::default(),
                    acl: NO_PUT_OBJECT_ACL.into(),
                    policy_context: PutObjectPolicyContext::default(),
                    requested_object_lock: ObjectLockState::default(),
                })
                .map(|_| ())
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(15))]

    #[test]
    fn prop_retryable_failure_after_publication_never_escapes_across_operations(
        order_keys in any::<[u64; 7]>(),
    ) {
        for operation in publication_failure_operation_order(order_keys) {
            let tmp = test_util::tempdir();
            let storage = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
            let coord = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
                test_storage_route_handle(Arc::clone(&storage)),
                "us-east-1".to_string(),
                None,
                test_sse_s3_provider(),
                BackgroundWorkerMode::none(),
            )
            .unwrap();
            let bucket = trusted_bucket_name("publication-failure-property");
            let key = trusted_object_key("key");
            if !matches!(operation, PublicationFailureOperation::CreateBucket) {
                coord
                    .create_bucket_for_owner("default-owner", bucket.as_str(), false)
                    .unwrap();
            }

            let stream_session = if matches!(operation, PublicationFailureOperation::FinalizeStreamPut) {
                let session_id = begin_stream_put_test(&coord, bucket.as_str(), key.as_str()).unwrap();
                coord
                    .append_plaintext_stream_segment_for_test(
                        bucket.as_str(),
                        key.as_str(),
                        &session_id,
                        0,
                        b"published-stream-put",
                    )
                    .unwrap();
                Some(session_id)
            } else {
                None
            };

            let before = observe_publication_failure_operation(
                operation,
                &coord,
                &storage,
                &bucket,
                &key,
            );
            let published = Arc::new(AtomicBool::new(false));
            let published_for_hook = Arc::clone(&published);
            let command_kind = operation.command_kind();
            let hook: storage::test_support::TestMetadataCommandApplyHook = Arc::new(move |kind| {
                if kind == command_kind && !published_for_hook.swap(true, Ordering::SeqCst) {
                    return Err(storage::test_support::injected_retryable_convergence_failure());
                }
                Ok(())
            });
            let apply_hook_guard = if operation.is_object_operation() {
                storage.test_install_after_object_metadata_command_primary_apply_hook(
                    &bucket,
                    &key,
                    hook,
                )
            } else {
                storage.test_install_after_bucket_metadata_command_primary_apply_hook(&bucket, hook)
            };
            let post_publication_reads = Arc::new(AtomicUsize::new(0));
            let post_publication_reads_for_hook = Arc::clone(&post_publication_reads);
            let published_for_read_hook = Arc::clone(&published);
            let read_hook_guard = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
                target: Some(bucket.clone()),
                before_bucket_metadata_read: Some(Arc::new(move || {
                    if published_for_read_hook.load(Ordering::SeqCst) {
                        post_publication_reads_for_hook.fetch_add(1, Ordering::SeqCst);
                    }
                })),
                ..BucketScopedTestHooks::default()
            });

            let result = execute_publication_failure_operation(
                operation,
                &coord,
                &bucket,
                &key,
                stream_session.as_ref(),
            );
            prop_assert_eq!(
                post_publication_reads.load(Ordering::SeqCst),
                0,
                "bucket metadata was read after publication for {:?}",
                operation,
            );
            storage.head_bucket_info(&bucket).unwrap();
            storage
                .get_bucket_subresource(
                    &bucket,
                    storage::OpaqueBucketSubresourceKind::Lifecycle,
                )
                .unwrap();
            storage.get_bucket_tags(&bucket).unwrap();
            prop_assert_eq!(
                post_publication_reads.load(Ordering::SeqCst),
                3,
                "post-publication read observer did not intercept its head, lifecycle, and tag canary reads for {:?}",
                operation,
            );
            drop(apply_hook_guard);
            drop(read_hook_guard);
            let after = observe_publication_failure_operation(
                operation,
                &coord,
                &storage,
                &bucket,
                &key,
            );
            let retryable = matches!(
                &result,
                Err(ServerError::SlowDown | ServerError::OperationAborted)
            );

            prop_assert!(published.load(Ordering::SeqCst), "fault was not injected for {operation:?}");
            prop_assert!(
                !retryable || before == after,
                "retryable result escaped after changing visible state for {operation:?}: before={before:?} after={after:?} result={result:?}",
            );
            prop_assert_ne!(
                before,
                after,
                "published operation did not change visible state: {:?}",
                operation,
            );
            prop_assert!(
                result.is_ok(),
                "published operation returned an error after an injected response failure: operation={operation:?} result={result:?}",
            );
        }
    }
}

fn install_malformed_lifecycle_for_put_test(coord: &Coordinator, bucket: &BucketName) {
    coord
        .storage_node()
        .put_bucket_subresource_and_load_info(
            bucket,
            storage::PutBucketSubresource::lifecycle("<LifecycleConfiguration><Rule><ID>truncated"),
        )
        .unwrap();
}

#[test]
fn direct_put_rejects_malformed_stored_lifecycle_before_object_metadata_changes() {
    let tmp = test_util::tempdir();
    let storage = open_test_storage_cluster(tmp.path(), &[0, 1]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage));
    let bucket = trusted_bucket_name("malformed-lifecycle-direct-put");
    let key = trusted_object_key("key");
    coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    install_malformed_lifecycle_for_put_test(&coord, &bucket);
    let before = storage
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();

    let error = execute_publication_failure_operation(
        PublicationFailureOperation::DirectPut,
        &coord,
        &bucket,
        &key,
        None,
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::InternalError { .. }));

    let after = storage
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();
    assert!(
        after.is_same_position_as(&before),
        "invalid stored lifecycle must be rejected before direct PUT reserves or publishes metadata"
    );
    assert_eq!(
        observe_publication_failure_operation(
            PublicationFailureOperation::DirectPut,
            &coord,
            &storage,
            &bucket,
            &key,
        ),
        PublicationFailureObservation::Object(None),
    );
}

#[test]
fn stream_put_rejects_malformed_stored_lifecycle_before_finalize_metadata_changes() {
    let tmp = test_util::tempdir();
    let storage = open_test_storage_cluster(tmp.path(), &[0, 1]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage));
    let bucket = trusted_bucket_name("malformed-lifecycle-stream-put");
    let key = trusted_object_key("key");
    coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let session_id = begin_stream_put_test(&coord, bucket.as_str(), key.as_str()).unwrap();
    coord
        .append_plaintext_stream_segment_for_test(
            bucket.as_str(),
            key.as_str(),
            &session_id,
            0,
            b"stream-body",
        )
        .unwrap();
    install_malformed_lifecycle_for_put_test(&coord, &bucket);
    let before = storage
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();

    let error = execute_publication_failure_operation(
        PublicationFailureOperation::FinalizeStreamPut,
        &coord,
        &bucket,
        &key,
        Some(&session_id),
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::InternalError { .. }));

    let after = storage
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();
    assert!(
        after.is_same_position_as(&before),
        "invalid stored lifecycle must be rejected before stream finalization publishes metadata"
    );
    assert_eq!(
        observe_publication_failure_operation(
            PublicationFailureOperation::FinalizeStreamPut,
            &coord,
            &storage,
            &bucket,
            &key,
        ),
        PublicationFailureObservation::Object(None),
    );
}

fn setup_coordinator_with_only_reclaim_worker(
    storage_handle: StorageClusterRouteHandle,
    storage_cluster: Arc<StorageCluster>,
) -> Coordinator {
    Coordinator::new_with_shared_caches_and_background_sweeper_factories(
        storage_handle,
        Arc::clone(&storage_cluster),
        shared_caches_for_storage_cluster(&storage_cluster),
        "us-east-1".to_string(),
        None,
        Some(test_sse_s3_provider()),
        (
            true,
            false,
            |_, _| Ok(LifecycleSweeper::disabled()),
            |storage_handle| Ok(ShardScavengerSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardRepairSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardBackfillSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(StreamSessionSweeper::disabled(storage_handle.clone())),
        ),
    )
    .unwrap()
}

#[test]
fn coordinator_storage_node_tracks_runtime_map_handle_install() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();

    assert!(Arc::ptr_eq(&coord.storage_node(), &initial));

    let next_tmp = test_util::tempdir();
    let candidate =
        make_dynamic_runtime_map_candidate(open_test_storage_cluster(next_tmp.path(), &[0, 1]));
    assert!(!Arc::ptr_eq(&coord.storage_node(), &candidate));
    runtime_handle.install(Arc::clone(&candidate)).unwrap();

    assert!(Arc::ptr_eq(&coord.storage_node(), &candidate));
}

#[test]
fn arc_storage_cluster_coordinator_constructor_rejects_dynamic_authority() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);

    let result = Coordinator::new_with_managed_key_provider_for_storage_cluster(
        initial,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
    );

    assert!(matches!(
        result,
        Err(ServerError::InternalError { reason })
            if reason == "dynamic route authority requires a runtime-map publication capability"
    ));
}

#[test]
fn buffered_metadata_operations_recheck_request_admission_deadline_before_storage_access() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&initial));
    create_bucket_for_owner_with_flags(
        &initial_coord,
        "default-owner",
        &CanonicalUserId::from_principal("default-owner"),
        "bucket",
        false,
        false,
        true,
    )
    .unwrap();
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let (cluster, runtime_handle, route_handle, coord, admission) =
        storage::clock::with_time_override(1_000, || {
            let cluster = process_local_cluster_with_route_map_validity(
                &initial,
                RouteMapValidity::until_ms(5_000).unwrap(),
            );
            let (runtime_handle, route_handle) =
                test_dynamic_storage_route_handles(Arc::clone(&cluster));
            let coord = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            route_handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
            let admission = coord.admit_storage_route_for_request().unwrap();
            (cluster, runtime_handle, route_handle, coord, admission)
        });

    storage::clock::with_time_override(1_000, || {
        cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    });
    let fresh_admission = storage::clock::with_time_override(1_000, || {
        coord.admit_storage_route_for_request().unwrap()
    });
    let candidate_tmp = test_util::tempdir();
    let candidate = open_dynamic_test_storage_cluster(candidate_tmp.path(), &[0]);
    let installer = thread::spawn(move || {
        storage::clock::with_time_override(1_000, || {
            runtime_handle.install(candidate).unwrap();
        });
    });
    route_handle.test_wait_until_route_publication_is_pending();
    storage::clock::with_time_override(6_000, || {
        // Publication freezes each request at the deadline effective when it
        // was admitted: the original request is expired while the later
        // baseline admission remains valid.
        cluster
            .head_bucket_info(&trusted_bucket_name("bucket"))
            .unwrap();
        let request = bucket_request_with_expected_owner("bucket", test_requester(), None);
        let object_request = GetObjectRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
            sse_customer: None,
        };
        let object_part_request = GetObjectPartRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            part_number: 1,
            cond: NO_READ,
            sse_customer: None,
        };
        let object_attributes_request = GetObjectAttributesRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
            want_parts: false,
            part_number_marker: None,
            max_parts: 1_000,
            sse_customer: None,
        };
        let object_metadata_request = object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        );
        let put_tags = object_tag_set(
            "<Tagging><TagSet><Tag><Key>expired</Key><Value>route</Value></Tag></TagSet></Tagging>",
        );
        let put_tags_request = PutObjectTagsRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            tags: &put_tags,
        };
        let put_retention_request = PutObjectRetentionRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            retention: ObjectRetention::new(ObjectLockMode::Governance, 3_600).unwrap(),
            bypass_governance: false,
        };
        let put_legal_hold_request = PutObjectLegalHoldRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            legal_hold: LegalHoldStatus::On,
        };
        let put_acl_request = PutObjectAclRequest {
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            acl: PutObjectAclInput::Canned(PutObjectAcl::PublicRead),
            policy_context: PutObjectPolicyContext::default()
                .with_default_canned_acl(PutObjectAcl::PublicRead.policy_condition_value()),
        };
        let put_cors_request = PutBucketConfigRequest {
            bucket: bucket_request_with_expected_owner(
                "bucket",
                test_requester(),
                None,
            ),
            config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://expired.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
        };
        let put_bucket_tags_request = PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(
                "bucket",
                test_requester(),
                None,
            ),
            tags: bucket_tag_set("<Tagging><TagSet><Tag><Key>expired</Key><Value>route</Value></Tag></TagSet></Tagging>"),
        };
        let put_lifecycle_request = PutBucketConfigRequest {
            bucket: bucket_request_with_expected_owner(
                "bucket",
                test_requester(),
                None,
            ),
            config: "<LifecycleConfiguration><Rule><ID>expired-route</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
        };
        let put_policy_request = PutBucketPolicyRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            config: r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"default-owner"},"Action":"s3:GetBucketPolicy","Resource":"arn:aws:s3:::bucket"}]}"#,
            confirm_remove_self_bucket_access: false,
        };
        let put_versioning_request = PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            state: BucketVersioningState::Enabled,
        };
        let put_object_lock_request = PutBucketObjectLockConfigurationRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            config: BucketObjectLockConfigurationUpdate {
                object_lock_enabled: Some(true),
                default_retention: Some(ObjectLockDefaultRetention {
                    mode: ObjectLockMode::Governance,
                    period: s3_types::RetentionPeriod::days(1).unwrap(),
                }),
            },
        };
        let put_encryption_request = PutBucketEncryptionRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            config: BucketEncryptionConfig {
                default_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
                sse_c_blocked: true,
            },
        };
        let put_abac_request = PutBucketAbacRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            enabled: true,
        };
        let put_public_access_block_request = PutBucketPublicAccessBlockRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            config: PublicAccessBlockConfig {
                block_public_acls: true,
                ignore_public_acls: true,
                block_public_policy: false,
                restrict_public_buckets: false,
            },
        };
        let put_ownership_controls_request = PutBucketOwnershipControlsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            config: BucketOwnershipControls {
                object_ownership: BucketObjectOwnership::BucketOwnerPreferred,
            },
        };
        let put_bucket_acl_request = PutBucketAclRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            acl: PutBucketAclInput::Canned(BucketAcl::PublicRead),
            policy_context: PutObjectPolicyContext::default()
                .with_default_canned_acl(Some("public-read")),
        };
        let create_bucket_request = CreateBucketRequest {
            name: trusted_bucket_name("expired-create"),
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        };
        let multipart_metadata = MetadataBlob::new();
        let create_multipart_request = CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "expired-multipart",
                test_requester(),
                None,
            ),
            metadata: &multipart_metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            encryption: WriteEncryptionRequest::none(),
        };
        let control_request = BucketTagControlRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        };
        let control_request_tags = vec![("expired".to_string(), "route".to_string())];
        let put_control_request = PutBucketTagControlRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            },
            tags: put_bucket_tags_request.tags.clone(),
            request_tags: &control_request_tags,
        };
        let put_untag_control_request = PutBucketTagsForUntagResourceRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            },
            tags: put_bucket_tags_request.tags.clone(),
            request_tags: &control_request_tags,
        };
        let delete_untag_control_request = UntagBucketTagControlRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            },
            request_tags: &control_request_tags,
        };
        let baseline_cors = coord
            .get_bucket_cors_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_bucket_tags = coord
            .get_bucket_tags_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_lifecycle = coord
            .get_bucket_lifecycle_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_policy = coord
            .get_bucket_policy_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_versioning = coord
            .get_bucket_versioning_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_object_lock = coord
            .get_bucket_object_lock_configuration_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_encryption = coord
            .get_bucket_encryption_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_abac = coord
            .get_bucket_abac_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_public_access_block = coord
            .get_bucket_public_access_block_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_ownership_controls = coord
            .get_bucket_ownership_controls_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_bucket_acl = coord
            .get_bucket_acl_on_admitted_route(&fresh_admission, &request)
            .unwrap();
        let baseline_tags = coord
            .get_object_tags_on_admitted_route(&fresh_admission, &object_metadata_request)
            .unwrap();
        let baseline_retention = coord
            .get_object_retention_on_admitted_route(&fresh_admission, &object_metadata_request)
            .unwrap();
        let baseline_legal_hold = coord
            .get_object_legal_hold_on_admitted_route(&fresh_admission, &object_metadata_request)
            .unwrap();
        let baseline_acl = coord
            .get_object_acl_on_admitted_route(&fresh_admission, &object_metadata_request)
            .unwrap();
        for (operation, result) in [
            (
                "CreateBucket",
                coord.create_bucket_on_admitted_route(&admission, &create_bucket_request),
            ),
            (
                "DeleteBucket",
                coord.delete_bucket_on_admitted_route(&admission, &request),
            ),
            (
                "ListBuckets",
                coord
                    .list_buckets_on_admitted_route(
                        &admission,
                        &ListBucketsRequest {
                            requester: test_requester(),
                        },
                    )
                    .map(|_| ()),
            ),
            (
                "HeadBucket",
                coord
                    .head_bucket_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketLocation",
                coord.get_bucket_location_on_admitted_route(&admission, &request),
            ),
            (
                "GetBucketVersioning",
                coord
                    .get_bucket_versioning_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketObjectLockConfiguration",
                coord
                    .get_bucket_object_lock_configuration_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketEncryption",
                coord
                    .get_bucket_encryption_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketCors",
                coord
                    .get_bucket_cors_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketTagging",
                coord
                    .get_bucket_tags_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketAbac",
                coord
                    .get_bucket_abac_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketLifecycle",
                coord
                    .get_bucket_lifecycle_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketPublicAccessBlock",
                coord
                    .get_bucket_public_access_block_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketOwnershipControls",
                coord
                    .get_bucket_ownership_controls_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketAcl",
                coord
                    .get_bucket_acl_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketPolicy",
                coord
                    .get_bucket_policy_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "GetBucketPolicyStatus",
                coord
                    .get_bucket_policy_status_on_admitted_route(&admission, &request)
                    .map(|_| ()),
            ),
            (
                "ListObjectsV2",
                coord
                    .list_objects_v2_on_admitted_route(
                        &admission,
                        &ListObjectsV2Request {
                            bucket: bucket_request_with_expected_owner(
                                "bucket",
                                test_requester(),
                                None,
                            ),
                            prefix: None,
                            delimiter: None,
                            continuation_token: None,
                            max_keys: 100,
                            requested_max_keys: Some(100),
                        },
                    )
                    .map(|_| ()),
            ),
            (
                "ListObjectVersions",
                coord
                    .list_object_versions_on_admitted_route(
                        &admission,
                        &ListObjectVersionsRequest {
                            bucket: bucket_request_with_expected_owner(
                                "bucket",
                                test_requester(),
                                None,
                            ),
                            prefix: None,
                            delimiter: None,
                            key_marker: None,
                            version_id_marker: None,
                            max_keys: 100,
                            requested_max_keys: Some(100),
                        },
                    )
                    .map(|_| ()),
            ),
            (
                "ListMultipartUploads",
                coord
                    .list_multipart_uploads_on_admitted_route(
                        &admission,
                        &ListMultipartUploadsRequest {
                            bucket: bucket_request_with_expected_owner(
                                "bucket",
                                test_requester(),
                                None,
                            ),
                            prefix: None,
                            delimiter: None,
                            key_marker: None,
                            upload_id_marker: None,
                            max_uploads: 100,
                        },
                    )
                    .map(|_| ()),
            ),
            (
                "CreateMultipartUpload",
                coord
                    .create_multipart_upload_on_admitted_route(
                        &admission,
                        &create_multipart_request,
                    )
                    .map(|_| ()),
            ),
            (
                "HeadObject",
                coord
                    .head_object_on_admitted_route(&admission, &object_request)
                    .map(|_| ()),
            ),
            (
                "HeadObjectPart",
                coord
                    .head_object_part_on_admitted_route(&admission, &object_part_request)
                    .map(|_| ()),
            ),
            (
                "GetObjectAttributes",
                coord
                    .get_object_attributes_on_admitted_route(&admission, &object_attributes_request)
                    .map(|_| ()),
            ),
            (
                "GetObjectTagging",
                coord
                    .get_object_tags_on_admitted_route(&admission, &object_metadata_request)
                    .map(|_| ()),
            ),
            (
                "GetObjectAcl",
                coord
                    .get_object_acl_on_admitted_route(&admission, &object_metadata_request)
                    .map(|_| ()),
            ),
            (
                "GetObjectRetention",
                coord
                    .get_object_retention_on_admitted_route(&admission, &object_metadata_request)
                    .map(|_| ()),
            ),
            (
                "GetObjectLegalHold",
                coord
                    .get_object_legal_hold_on_admitted_route(&admission, &object_metadata_request)
                    .map(|_| ()),
            ),
            (
                "PutObjectTagging",
                coord.put_object_tags_on_admitted_route(&admission, &put_tags_request),
            ),
            (
                "DeleteObjectTagging",
                coord.delete_object_tags_on_admitted_route(&admission, &object_metadata_request),
            ),
            (
                "PutObjectRetention",
                coord
                    .put_object_retention_on_admitted_route(&admission, &put_retention_request)
                    .map(|_| ()),
            ),
            (
                "PutObjectLegalHold",
                coord
                    .put_object_legal_hold_on_admitted_route(&admission, &put_legal_hold_request)
                    .map(|_| ()),
            ),
            (
                "PutObjectAcl",
                coord
                    .put_object_acl_on_admitted_route(&admission, &put_acl_request)
                    .map(|_| ()),
            ),
            (
                "PutBucketCors",
                coord.put_bucket_cors_on_admitted_route(&admission, &put_cors_request),
            ),
            (
                "DeleteBucketCors",
                coord.delete_bucket_cors_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketTagging",
                coord.put_bucket_tags_on_admitted_route(&admission, &put_bucket_tags_request),
            ),
            (
                "DeleteBucketTagging",
                coord.delete_bucket_tags_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketLifecycle",
                coord.put_bucket_lifecycle_on_admitted_route(&admission, &put_lifecycle_request),
            ),
            (
                "DeleteBucketLifecycle",
                coord.delete_bucket_lifecycle_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketPolicy",
                coord.put_bucket_policy_on_admitted_route(&admission, &put_policy_request),
            ),
            (
                "DeleteBucketPolicy",
                coord.delete_bucket_policy_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketVersioning",
                coord.put_bucket_versioning_on_admitted_route(&admission, &put_versioning_request),
            ),
            (
                "PutBucketObjectLockConfiguration",
                coord.put_bucket_object_lock_configuration_on_admitted_route(
                    &admission,
                    &put_object_lock_request,
                ),
            ),
            (
                "PutBucketEncryption",
                coord.put_bucket_encryption_on_admitted_route(&admission, &put_encryption_request),
            ),
            (
                "DeleteBucketEncryption",
                coord.delete_bucket_encryption_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketAbac",
                coord.put_bucket_abac_on_admitted_route(&admission, &put_abac_request),
            ),
            (
                "PutBucketPublicAccessBlock",
                coord.put_bucket_public_access_block_on_admitted_route(
                    &admission,
                    &put_public_access_block_request,
                ),
            ),
            (
                "DeleteBucketPublicAccessBlock",
                coord.delete_bucket_public_access_block_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketOwnershipControls",
                coord.put_bucket_ownership_controls_on_admitted_route(
                    &admission,
                    &put_ownership_controls_request,
                ),
            ),
            (
                "DeleteBucketOwnershipControls",
                coord.delete_bucket_ownership_controls_on_admitted_route(&admission, &request),
            ),
            (
                "PutBucketAcl",
                coord.put_bucket_acl_on_admitted_route(&admission, &put_bucket_acl_request),
            ),
            (
                "ListTagsForResource",
                coord
                    .get_bucket_tags_for_control_action_on_admitted_route(
                        &admission,
                        &control_request,
                        &[],
                        BucketTagControlAction::ListTagsForResource,
                    )
                    .map(|_| ()),
            ),
            (
                "TagResource",
                coord.put_bucket_tags_for_tag_resource_on_admitted_route(
                    &admission,
                    &put_control_request,
                ),
            ),
            (
                "UntagResourcePut",
                coord.put_bucket_tags_for_untag_resource_on_admitted_route(
                    &admission,
                    &put_untag_control_request,
                ),
            ),
            (
                "UntagResourceDelete",
                coord.delete_bucket_tags_for_untag_resource_on_admitted_route(
                    &admission,
                    &delete_untag_control_request,
                ),
            ),
        ] {
            let error = result.expect_err(operation);
            assert_pressure_evidence(&error, "store_topology_failure");
        }
        assert_eq!(
            coord
                .get_object_tags_on_admitted_route(&fresh_admission, &object_metadata_request)
                .unwrap(),
            baseline_tags
        );
        assert_eq!(
            coord
                .get_object_retention_on_admitted_route(&fresh_admission, &object_metadata_request)
                .unwrap(),
            baseline_retention
        );
        assert_eq!(
            coord
                .get_object_legal_hold_on_admitted_route(
                    &fresh_admission,
                    &object_metadata_request,
                )
                .unwrap(),
            baseline_legal_hold
        );
        assert_eq!(
            coord
                .get_object_acl_on_admitted_route(&fresh_admission, &object_metadata_request)
                .unwrap(),
            baseline_acl
        );
        assert_eq!(
            coord
                .get_bucket_cors_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_cors
        );
        assert_eq!(
            coord
                .get_bucket_tags_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_bucket_tags
        );
        assert_eq!(
            coord
                .get_bucket_lifecycle_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_lifecycle
        );
        assert_eq!(
            coord
                .get_bucket_policy_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_policy
        );
        assert_eq!(
            coord
                .get_bucket_versioning_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_versioning
        );
        assert_eq!(
            coord
                .get_bucket_object_lock_configuration_on_admitted_route(&fresh_admission, &request,)
                .unwrap(),
            baseline_object_lock
        );
        assert_eq!(
            coord
                .get_bucket_encryption_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_encryption
        );
        assert_eq!(
            coord
                .get_bucket_abac_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_abac
        );
        assert_eq!(
            coord
                .get_bucket_public_access_block_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_public_access_block
        );
        assert_eq!(
            coord
                .get_bucket_ownership_controls_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_ownership_controls
        );
        assert_eq!(
            coord
                .get_bucket_acl_on_admitted_route(&fresh_admission, &request)
                .unwrap(),
            baseline_bucket_acl
        );
        assert!(!coord
            .bucket_exists_on_admitted_route(
                &fresh_admission,
                &trusted_bucket_name("expired-create"),
            )
            .unwrap());
        assert_eq!(
            storage::test_support::multipart_upload_count_for_bucket(
                &cluster,
                &trusted_bucket_name("bucket"),
            )
            .unwrap(),
            0
        );
    });
    drop(fresh_admission);
    drop(admission);
    installer.join().unwrap();
}

#[test]
fn object_metadata_mutation_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let request_tags = object_tag_set(
        "<Tagging><TagSet><Tag><Key>late</Key><Value>write</Value></Tag></TagSet></Tagging>",
    );
    let request = PutObjectTagsRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        tags: &request_tags,
    };
    let error = coord
        .put_object_tags_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_object_tags_on_admitted_route(&fresh_admission, &request.object)
            .unwrap(),
        None
    );
    coord
        .put_object_tags_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert_eq!(
        coord
            .get_object_tags_on_admitted_route(&fresh_admission, &request.object)
            .unwrap()
            .as_ref(),
        Some(request.tags)
    );
}

#[test]
fn direct_put_expires_at_generation_reservation_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let request = PutObjectRequest {
        encryption: WriteEncryptionRequest::none(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        object: object_request_with_expected_owner("bucket", "late-put", test_requester(), None),
        data: b"must not publish",
        metadata: &MetadataBlob::new(),
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        cond: NO_WRITE,
        acl: NO_PUT_OBJECT_ACL.into(),
    };
    let error = coord
        .put_object_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);
    clock.set(1_000);

    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-put"),
        )
        .unwrap()
        .is_none());

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    coord
        .put_object_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-put"),
        )
        .unwrap()
        .is_some());
}

#[test]
fn direct_put_expiring_at_staged_shard_effect_writes_no_payload() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(move |_| {
            hook_clock.set(4_500);
            Ok(())
        }),
    );
    let request = PutObjectRequest {
        encryption: WriteEncryptionRequest::none(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        object: object_request_with_expected_owner(
            "bucket",
            "late-payload",
            test_requester(),
            None,
        ),
        data: b"must not publish",
        metadata: &MetadataBlob::new(),
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        cond: NO_WRITE,
        acl: NO_PUT_OBJECT_ACL.into(),
    };
    let error = coord
        .put_object_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    let attempted = hook.finish();
    drop(admission);
    clock.set(1_000);

    assert_eq!(
        attempted.count(),
        1,
        "direct PUT must reach the first staged-shard effect boundary"
    );
    assert!(attempted.all_absent().unwrap());

    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-payload"),
        )
        .unwrap()
        .is_none());

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    coord
        .put_object_on_admitted_route(&fresh_admission, &request)
        .unwrap();
}

#[test]
fn direct_put_expiring_after_first_staged_shard_cleans_partial_payload() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(move |attempt| {
            if attempt == 2 {
                hook_clock.set(4_500);
            }
            Ok(())
        }),
    );
    let request = PutObjectRequest {
        encryption: WriteEncryptionRequest::none(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        object: object_request_with_expected_owner(
            "bucket",
            "partial-late-payload",
            test_requester(),
            None,
        ),
        data: b"must not publish",
        metadata: &MetadataBlob::new(),
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        cond: NO_WRITE,
        acl: NO_PUT_OBJECT_ACL.into(),
    };
    let error = coord
        .put_object_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    let attempted = hook.finish();
    drop(admission);
    clock.set(1_000);

    assert_eq!(
        attempted.count(),
        2,
        "the first shard must be written before the second write expires"
    );
    assert!(
        attempted.all_absent().unwrap(),
        "route expiry must remove every partially written direct-PUT shard"
    );
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("partial-late-payload"),
        )
        .unwrap()
        .is_none());
}

#[test]
fn stream_put_creation_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_stream_put_create_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = match coord.begin_stream_put_with_storage_admission_and_cleanup_deadline(
        &admission,
        &AuthorizePutObjectRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "late-stream-create",
                test_requester(),
                None,
            ),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: Ok(crate::coordinator::WriteObjectLock::Other(
                ObjectLockState::default(),
            )),
            tags: None,
            encryption: WriteEncryptionRequest::none(),
        },
        admission.authority_valid_until_ms(),
    ) {
        Ok(_) => panic!("expired stream creation unexpectedly succeeded"),
        Err(error) => error,
    };
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);
    assert_eq!(
        storage::test_support::stream_upload_session_count_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-stream-create"),
        )
        .unwrap(),
        0,
        "expired creation must not publish a stream session"
    );

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    let cleanup = coord
        .retained_stream_upload_cleanup(
            &fresh_admission,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-stream-create"),
        )
        .unwrap();
    let prepared = coord
        .begin_stream_put_with_storage_admission_and_cleanup_deadline(
            &fresh_admission,
            &AuthorizePutObjectRequest {
                object: object_request_with_expected_owner(
                    "bucket",
                    "late-stream-create",
                    test_requester(),
                    None,
                ),
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: Ok(crate::coordinator::WriteObjectLock::Other(
                    ObjectLockState::default(),
                )),
                tags: None,
                encryption: WriteEncryptionRequest::none(),
            },
            fresh_admission.authority_valid_until_ms(),
        )
        .unwrap();
    drop(fresh_admission);
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &prepared.session_id)
        .unwrap();
}

#[test]
fn promoted_put_expires_inside_stream_append_and_cleans_staged_payload() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let shard_hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(|_| Ok(())),
    );
    let hook_clock = clock.control();
    let append_hook = cluster
        .test_install_before_stream_append_command_id_hook(Arc::new(move || hook_clock.set(4_500)));
    let data = vec![0x5a; INTERNAL_SEGMENT_SIZE + 1];
    let request = PutObjectRequest {
        encryption: WriteEncryptionRequest::none(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        object: object_request_with_expected_owner(
            "bucket",
            "late-promoted-put",
            test_requester(),
            None,
        ),
        data: &data,
        metadata: &MetadataBlob::new(),
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        cond: NO_WRITE,
        acl: NO_PUT_OBJECT_ACL.into(),
    };
    let error = coord
        .put_object_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(append_hook);
    let attempted = shard_hook.finish();
    drop(admission);
    clock.set(1_000);

    assert!(
        attempted.count() > 0,
        "promoted PUT must stage shards before the append-publication hook"
    );
    assert!(
        attempted.all_absent().unwrap(),
        "expired promoted PUT must remove staged shards"
    );
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-promoted-put"),
        )
        .unwrap()
        .is_none());
    assert_eq!(
        storage::test_support::stream_upload_session_count_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-promoted-put"),
        )
        .unwrap(),
        0,
        "the failed buffered PUT must abort its promoted stream session"
    );
}

#[test]
fn copy_object_expires_inside_destination_append_and_cleans_stream_state() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "copy-source",
                test_requester(),
                None,
            ),
            data: b"copy payload must not be published after route expiry",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let shard_hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(|_| Ok(())),
    );
    let hook_clock = clock.control();
    let append_hook = cluster
        .test_install_before_stream_append_command_id_hook(Arc::new(move || hook_clock.set(4_500)));
    let error = coord
        .copy_object_on_admitted_route(
            &admission,
            &CopyObjectRequest {
                source: copy_source("bucket", "copy-source", None),
                destination: object_request_with_expected_owner(
                    "bucket",
                    "late-copy-destination",
                    test_requester(),
                    None,
                ),
                dst_condition: NO_WRITE,
                directive: MetadataDirective::Copy,
                website_redirect_location: None,
                tagging: TaggingDirective::Copy,
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                destination_encryption: WriteEncryptionRequest::none(),
                object_lock: ObjectLockState::default(),
            },
        )
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(append_hook);
    let attempted = shard_hook.finish();
    drop(admission);
    clock.set(1_000);

    assert!(
        attempted.count() > 0,
        "CopyObject must stage destination shards before append publication"
    );
    assert!(
        attempted.all_absent().unwrap(),
        "expired CopyObject must remove every staged destination shard"
    );
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-copy-destination"),
        )
        .unwrap()
        .is_none());
    assert_eq!(
        storage::test_support::stream_upload_session_count_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-copy-destination"),
        )
        .unwrap(),
        0,
        "failed CopyObject must abort its destination stream session through retained cleanup"
    );
}

#[test]
fn copy_object_heartbeats_destination_stream_reservation_before_finalize() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "copy-source",
                test_requester(),
                None,
            ),
            data: b"copy payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let clock = storage::test_support::test_time_override_guard(1_000);
    let create_clock = clock.control();
    let create_hook_pending = Arc::new(AtomicBool::new(true));
    let create_hook_pending_for_hook = Arc::clone(&create_hook_pending);
    let _create_hook = storage_cluster.test_install_before_metadata_command_pending_install_hook(
        Arc::new(move || {
            if create_hook_pending_for_hook.swap(false, Ordering::SeqCst) {
                // Session creation consumed nine seconds of the original
                // reservation. CopyObject must renew before reading source data.
                create_clock.set(10_000);
            }
        }),
    );
    let read_clock = clock.control();
    let _read_hook =
        storage_cluster.test_install_before_payload_shard_read_action(Arc::new(move || {
            // Model the first source read consuming another ten seconds.
            read_clock.set(20_000);
        }));
    let write_clock = clock.control();
    let _write_hook =
        storage_cluster.test_install_before_payload_shard_write_action(Arc::new(move || {
            // Move the clock during destination shard writes. Lease maintenance
            // inside the write loop must renew before the next shard.
            write_clock.set(30_000);
        }));
    let append_clock = clock.control();
    let _append_hook =
        storage_cluster.test_install_before_stream_append_command_id_hook(Arc::new(move || {
            // Model append commit consuming its separate ten-second budget.
            append_clock.set(40_000);
        }));
    let finalize_clock = clock.control();
    let _finalize_hook = storage_cluster.test_install_before_stream_put_finalize_command_id_hook(
        Arc::new(move || {
            // The post-append checkpoint must also renew the reservation for
            // the remaining copy and finalization work.
            finalize_clock.set(50_000);
        }),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let result = coord
        .copy_object_on_admitted_route(
            &admission,
            &CopyObjectRequest {
                source: copy_source("bucket", "copy-source", None),
                destination: object_request_with_expected_owner(
                    "bucket",
                    "copy-destination",
                    test_requester(),
                    None,
                ),
                dst_condition: NO_WRITE,
                directive: MetadataDirective::Copy,
                website_redirect_location: None,
                tagging: TaggingDirective::Copy,
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                destination_encryption: WriteEncryptionRequest::none(),
                object_lock: ObjectLockState::default(),
            },
        )
        .unwrap();
    assert!(!create_hook_pending.load(Ordering::SeqCst));

    assert_eq!(
        result.etag,
        format_etag(checksum::crc64::checksum(b"copy payload"))
    );
    let copied = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request("bucket", "copy-destination", None, test_requester()),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(copied.body.read_all().unwrap(), b"copy payload");
}

#[test]
fn upload_part_copy_expires_inside_destination_append_and_cleans_stream_state() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "part-copy-source",
                test_requester(),
                None,
            ),
            data: b"UploadPartCopy payload must not publish after route expiry",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = initial_coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "late-part-copy-destination",
                test_requester(),
                None,
            ),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let shard_hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(|_| Ok(())),
    );
    let hook_clock = clock.control();
    let hook_cluster = Arc::clone(&cluster);
    let append_hook =
        cluster.test_install_before_stream_append_command_id_hook(Arc::new(move || {
            let bucket = trusted_bucket_name("bucket");
            let key = trusted_object_key("late-part-copy-destination");
            let session_ids = storage::test_support::stream_upload_session_ids_for_object(
                &hook_cluster,
                &bucket,
                &key,
            )
            .unwrap();
            let [session_id] = session_ids.as_slice() else {
                panic!("UploadPartCopy must have exactly one destination stream session")
            };
            assert_eq!(
                storage::test_support::stream_upload_session_cleanup_after(
                    &hook_cluster,
                    &bucket,
                    &key,
                    session_id,
                )
                .unwrap(),
                Some(5_000),
                "the admitted multipart route must persist its captured authority deadline"
            );
            hook_clock.set(4_500);
        }));
    let error = coord
        .upload_part_copy_on_admitted_route(
            &admission,
            &UploadPartCopyRequest {
                source: copy_source("bucket", "part-copy-source", None),
                upload: multipart_object_request_with_expected_owner(
                    "bucket",
                    "late-part-copy-destination",
                    &upload.upload_id,
                    test_requester(),
                    None,
                ),
                part_number: 1,
                copy_source_range: None,
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                sse_customer: None,
            },
        )
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(append_hook);
    let attempted = shard_hook.finish();
    drop(admission);

    assert!(
        attempted.count() > 0,
        "UploadPartCopy must stage destination shards before append publication"
    );
    assert!(
        attempted.all_absent().unwrap(),
        "expired UploadPartCopy must remove every staged destination shard"
    );
    assert_eq!(
        storage::test_support::stream_upload_session_count_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-part-copy-destination"),
        )
        .unwrap(),
        0,
        "failed UploadPartCopy must abort its destination stream session"
    );
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("late-part-copy-destination"),
        &upload.upload_id,
    )
    .expect("failed UploadPartCopy must preserve the active multipart upload"));
}

#[test]
fn streamed_upload_part_expires_inside_append_and_cleans_staged_payload() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let upload = initial_coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "late-streamed-part",
                test_requester(),
                None,
            ),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("late-streamed-part");
    let cleanup = coord
        .retained_stream_upload_cleanup(&admission, &bucket, &key)
        .unwrap();
    let begin = coord
        .begin_stream_part_on_admitted_route(
            &admission,
            &BeginStreamPartRequest {
                upload: multipart_object_request_with_expected_owner(
                    "bucket",
                    "late-streamed-part",
                    &upload.upload_id,
                    test_requester(),
                    None,
                ),
                part_number: 1,
                policy_context: PutObjectPolicyContext::default(),
                sse_customer: None,
            },
        )
        .unwrap();
    assert_eq!(
        storage::test_support::stream_upload_session_cleanup_after(
            &cluster,
            &bucket,
            &key,
            &begin.session_id,
        )
        .unwrap(),
        Some(5_000),
        "ordinary UploadPart must persist the captured admission deadline"
    );
    let shard_hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &cluster,
        Arc::new(|_| Ok(())),
    );
    let hook_clock = clock.control();
    let append_hook = cluster
        .test_install_before_stream_append_command_id_hook(Arc::new(move || hook_clock.set(4_500)));
    let error = coord
        .append_stream_part_data_on_admitted_route(
            &admission,
            &AppendStreamPartRequest {
                bucket: bucket.clone(),
                key: key.clone(),
                upload_id: &upload.upload_id,
                session_id: &begin.session_id,
                part_number: 1,
                segment_index: 0,
                data: b"ordinary UploadPart payload must not publish after route expiry",
                sse_customer: None,
            },
        )
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(append_hook);
    let attempted = shard_hook.finish();

    assert!(
        attempted.count() > 0,
        "ordinary UploadPart must stage shards before append publication"
    );
    assert!(
        attempted.all_absent().unwrap(),
        "expired ordinary UploadPart must remove every staged shard"
    );
    assert!(cluster
        .test_capture_stream_upload_payload(&bucket, &key, &begin.session_id)
        .unwrap()
        .is_empty());
    assert!(storage::test_support::stream_upload_session_exists(
        &cluster,
        &bucket,
        &key,
        &begin.session_id,
    )
    .unwrap());
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &begin.session_id)
        .unwrap();
    assert!(!storage::test_support::stream_upload_session_exists(
        &cluster,
        &bucket,
        &key,
        &begin.session_id,
    )
    .unwrap());
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &bucket,
        &key,
        &upload.upload_id,
    )
    .expect("failed ordinary UploadPart must preserve its multipart upload"));
}

#[test]
fn stream_put_finalization_expires_inside_command_build() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();
    let cleanup = coord
        .retained_stream_upload_cleanup(
            &admission,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-stream-finalize"),
        )
        .unwrap();
    let prepared = coord
        .begin_stream_put_with_storage_admission_and_cleanup_deadline(
            &admission,
            &AuthorizePutObjectRequest {
                object: object_request_with_expected_owner(
                    "bucket",
                    "late-stream-finalize",
                    test_requester(),
                    None,
                ),
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: Ok(crate::coordinator::WriteObjectLock::Other(
                    ObjectLockState::default(),
                )),
                tags: None,
                encryption: WriteEncryptionRequest::none(),
            },
            admission.authority_valid_until_ms(),
        )
        .unwrap();

    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_stream_put_finalize_command_id_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .finalize_authorized_stream_put_with_storage_admission(
            &admission,
            &AuthorizedFinalizeStreamPutRequest {
                session_id: &prepared.session_id,
                crc64: checksum::crc64::checksum(b""),
                total_size: 0,
                metadata_blob: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                cond: NO_WRITE,
            },
            &prepared.authorized_write,
        )
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    clock.set(1_000);
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-stream-finalize"),
        )
        .unwrap()
        .is_none());
    assert!(storage::test_support::stream_upload_session_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("late-stream-finalize"),
        &prepared.session_id,
    )
    .unwrap());
    drop(admission);
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &prepared.session_id)
        .unwrap();
}

#[test]
fn multipart_creation_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let metadata = MetadataBlob::new();
    let request = CreateMultipartUploadRequest {
        object: object_request_with_expected_owner(
            "bucket",
            "late-multipart",
            test_requester(),
            None,
        ),
        metadata: &metadata,
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        checksum: None,
        acl: NO_PUT_OBJECT_ACL.into(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::none(),
    };
    let error = coord
        .create_multipart_upload_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);
    assert_eq!(
        storage::test_support::multipart_upload_count_for_bucket(
            &cluster,
            &trusted_bucket_name("bucket"),
        )
        .unwrap(),
        0
    );

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    let created = coord
        .create_multipart_upload_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert_eq!(
        storage::test_support::multipart_upload_ids_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("late-multipart"),
        )
        .unwrap(),
        [created.upload_id]
    );
}

#[test]
fn multipart_abort_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let metadata = MetadataBlob::new();
    let create_request = CreateMultipartUploadRequest {
        object: object_request_with_expected_owner("bucket", "late-abort", test_requester(), None),
        metadata: &metadata,
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        checksum: None,
        acl: NO_PUT_OBJECT_ACL.into(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::none(),
    };
    let upload_id = initial_coord
        .create_multipart_upload(&create_request)
        .unwrap()
        .upload_id;

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let request = multipart_object_request_with_expected_owner(
        "bucket",
        "late-abort",
        &upload_id,
        test_requester(),
        None,
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .abort_multipart_upload_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    drop(hook);
    drop(admission);
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("late-abort"),
        &upload_id,
    )
    .unwrap());

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    coord
        .abort_multipart_upload_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert!(!storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("late-abort"),
        &upload_id,
    )
    .unwrap());
}

#[test]
fn multipart_completion_expires_at_final_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let (upload_id, parts) =
        create_upload_with_parts(&initial_coord, "bucket", "late-completion", &[(1, b"part")]);

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    drop(initial_coord);
    drop(initial);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let admission = coord.admit_storage_route_for_request().unwrap();

    let pending_install_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hook_count = Arc::clone(&pending_install_count);
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            if hook_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                hook_clock.set(4_500);
            }
        }));
    let request = CompleteMultipartUploadRequest {
        upload: multipart_object_request_with_expected_owner(
            "bucket",
            "late-completion",
            &upload_id,
            test_requester(),
            None,
        ),
        parts: &parts,
        claimed_checksum: None,
        expected_object_size: None,
        cond: &WriteCondition::default(),
        sse_customer: None,
    };
    let error = coord
        .complete_multipart_upload_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    assert!(pending_install_count.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    drop(hook);
    drop(admission);
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("late-completion"),
        &upload_id,
    )
    .unwrap());

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    coord
        .complete_multipart_upload_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert_eq!(
        coord
            .get_object(&GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    "bucket",
                    "late-completion",
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            })
            .unwrap()
            .body
            .read_all()
            .unwrap(),
        b"part"
    );
}

#[test]
fn multipart_completion_uses_captured_lifecycle_after_commit_deadline() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        "bucket",
        "<LifecycleConfiguration><Rule><ID>expire-completed</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();
    let (upload_id, parts) =
        create_upload_with_parts(&coord, "bucket", "logs/completed", &[(1, b"part")]);

    let clock = storage::test_support::test_time_override_guard(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_clock = clock.control();
    let hook = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "logs/completed".to_string())),
        after_multipart_complete_commit: Some(Arc::new(move || hook_clock.set(4_500))),
        ..ReclamationTestHooks::default()
    });
    let result = coord
        .complete_multipart_upload_on_admitted_route(
            &admission,
            &CompleteMultipartUploadRequest {
                upload: multipart_object_request_with_expected_owner(
                    "bucket",
                    "logs/completed",
                    &upload_id,
                    test_requester(),
                    None,
                ),
                parts: &parts,
                claimed_checksum: None,
                expected_object_size: None,
                cond: &WriteCondition::default(),
                sse_customer: None,
            },
        )
        .unwrap();
    let lifecycle = result
        .lifecycle_expiration
        .expect("captured lifecycle configuration should produce an expiration header");
    assert_eq!(lifecycle.rule_id.as_deref(), Some("expire-completed"));
    drop(hook);
    drop(admission);

    clock.set(1_000);
    assert_eq!(
        coord
            .get_object(&GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    "bucket",
                    "logs/completed",
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            })
            .unwrap()
            .body
            .read_all()
            .unwrap(),
        b"part"
    );
}

#[test]
fn list_parts_expires_after_authorization_and_uses_admitted_lifecycle_route() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        "bucket",
        "<LifecycleConfiguration><Rule><ID>abort-mpu</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();
    let metadata = MetadataBlob::new();
    let upload_id = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "logs/listed",
                test_requester(),
                None,
            ),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            encryption: WriteEncryptionRequest::none(),
        })
        .unwrap()
        .upload_id;

    let clock = storage::test_support::test_time_override_guard(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let request = ListPartsRequest {
        upload: multipart_object_request_with_expected_owner(
            "bucket",
            "logs/listed",
            &upload_id,
            test_requester(),
            None,
        ),
        part_number_marker: None,
        max_parts: 1_000,
    };
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_clock = clock.control();
    let hook = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "logs/listed".to_string())),
        after_list_parts_authorized: Some(Arc::new(move || hook_clock.set(4_500))),
        ..ReclamationTestHooks::default()
    });
    let error = coord
        .list_parts_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    drop(hook);
    drop(admission);
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("logs/listed"),
        &upload_id,
    )
    .unwrap());

    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let lifecycle_admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let lifecycle_hook = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "logs/listed".to_string())),
        after_list_parts_storage_list: Some(Arc::new(move || hook_clock.set(4_500))),
        ..ReclamationTestHooks::default()
    });
    let error = coord
        .list_parts_on_admitted_route(&lifecycle_admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(lifecycle_hook);
    drop(lifecycle_admission);

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    let listed = coord
        .list_parts_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    assert!(listed.parts.is_empty());
    let lifecycle = listed
        .lifecycle_abort
        .expect("admitted lifecycle snapshot should produce abort headers");
    assert_eq!(lifecycle.rule_id.as_deref(), Some("abort-mpu"));
}

#[test]
fn multipart_upload_target_preflights_reject_an_expired_admission() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let metadata = MetadataBlob::new();
    let upload_id = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "complete-preflight",
                test_requester(),
                None,
            ),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            encryption: WriteEncryptionRequest::none(),
        })
        .unwrap()
        .upload_id;
    let request = multipart_object_request_with_expected_owner(
        "bucket",
        "complete-preflight",
        &upload_id,
        test_requester(),
        None,
    );

    let clock = storage::test_support::test_time_override_guard(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    clock.set(4_500);
    let error = coord
        .validate_complete_multipart_upload_target_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    let error = coord
        .validate_in_progress_multipart_upload_target_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(admission);
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("complete-preflight"),
        &upload_id,
    )
    .unwrap());

    clock.set(1_000);
    let fresh_admission = coord.admit_storage_route_for_request().unwrap();
    coord
        .validate_complete_multipart_upload_target_on_admitted_route(&fresh_admission, &request)
        .unwrap();
    coord
        .validate_in_progress_multipart_upload_target_on_admitted_route(&fresh_admission, &request)
        .unwrap();
}

#[test]
fn list_parts_pins_runtime_map_after_authorization() {
    let bucket = "list-parts-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        handle.clone(),
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        bucket,
        "<LifecycleConfiguration><Rule><ID>abort-mpu</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();
    let metadata = MetadataBlob::new();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                bucket,
                "logs/archive",
                test_requester(),
                None,
            ),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            encryption: WriteEncryptionRequest::none(),
        })
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), "logs/archive".to_string())),
        after_list_parts_authorized: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    let result = coord
        .list_parts(&ListPartsRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "logs/archive",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number_marker: None,
            max_parts: 1_000,
        })
        .unwrap();
    assert!(result.parts.is_empty());
    assert_eq!(
        result
            .lifecycle_abort
            .as_ref()
            .and_then(|headers| headers.rule_id.as_deref()),
        Some("abort-mpu")
    );
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("ListParts hook should start route publication")
        .join()
        .unwrap();
}

#[test]
fn multipart_creation_uses_admitted_lifecycle_snapshot_after_commit_deadline() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        "bucket",
        "<LifecycleConfiguration><Rule><ID>abort-mpu</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();

    let clock = storage::test_support::test_time_override_guard(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_clock = clock.control();
    let _hook = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_multipart_create_commit: Some(Arc::new(move || hook_clock.set(4_500))),
        ..BucketWriteHandleTestHooks::default()
    });
    let metadata = MetadataBlob::new();
    let result = coord
        .create_multipart_upload_on_admitted_route(
            &admission,
            &CreateMultipartUploadRequest {
                object: object_request_with_expected_owner(
                    "bucket",
                    "logs/archive",
                    test_requester(),
                    None,
                ),
                metadata: &metadata,
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                checksum: None,
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                encryption: WriteEncryptionRequest::none(),
            },
        )
        .unwrap();
    assert_eq!(
        result
            .lifecycle_abort
            .as_ref()
            .and_then(|headers| headers.rule_id.as_deref()),
        Some("abort-mpu")
    );
    assert_eq!(
        storage::test_support::multipart_upload_ids_for_object(
            &cluster,
            &trusted_bucket_name("bucket"),
            &trusted_object_key("logs/archive"),
        )
        .unwrap(),
        [result.upload_id]
    );
}

#[test]
fn bucket_subresource_mutation_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let bucket_request = bucket_request_with_expected_owner("bucket", test_requester(), None);
    let put_request = PutBucketTagsRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        tags: bucket_tag_set(
            "<Tagging><TagSet><Tag><Key>late</Key><Value>write</Value></Tag></TagSet></Tagging>",
        ),
    };
    let clock = storage::test_support::test_time_override_guard(1_000);

    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .put_bucket_tags_on_admitted_route(&admission, &put_request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_bucket_tags_on_admitted_route(&admission, &bucket_request)
            .unwrap(),
        None
    );
    coord
        .put_bucket_tags_on_admitted_route(&admission, &put_request)
        .unwrap();
    assert_eq!(
        coord
            .get_bucket_tags_on_admitted_route(&admission, &bucket_request)
            .unwrap()
            .as_ref(),
        Some(&put_request.tags)
    );
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .delete_bucket_tags_on_admitted_route(&admission, &bucket_request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_bucket_tags_on_admitted_route(&admission, &bucket_request)
            .unwrap()
            .as_ref(),
        Some(&put_request.tags)
    );
}

#[test]
fn bucket_property_versioning_and_acl_mutations_expire_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    for bucket in ["property", "versioning", "acl"] {
        coord
            .create_bucket_for_owner("default-owner", bucket, false)
            .unwrap();
    }
    let clock = storage::test_support::test_time_override_guard(1_000);
    let public_access_block = PublicAccessBlockConfig {
        block_public_acls: true,
        ignore_public_acls: true,
        block_public_policy: false,
        restrict_public_buckets: false,
    };
    let property_request = PutBucketPublicAccessBlockRequest {
        bucket: bucket_request_with_expected_owner("property", test_requester(), None),
        config: public_access_block,
    };

    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .put_bucket_public_access_block_on_admitted_route(&admission, &property_request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_bucket_public_access_block_on_admitted_route(&admission, &property_request.bucket,)
            .unwrap(),
        None
    );
    coord
        .put_bucket_public_access_block_on_admitted_route(&admission, &property_request)
        .unwrap();
    assert_eq!(
        coord
            .get_bucket_public_access_block_on_admitted_route(&admission, &property_request.bucket,)
            .unwrap(),
        Some(public_access_block)
    );
    drop(admission);

    let versioning_request = PutBucketVersioningRequest {
        bucket: bucket_request_with_expected_owner("versioning", test_requester(), None),
        state: BucketVersioningState::Enabled,
    };
    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .put_bucket_versioning_on_admitted_route(&admission, &versioning_request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_bucket_versioning_on_admitted_route(&admission, &versioning_request.bucket)
            .unwrap(),
        BucketVersioningState::Disabled
    );
    coord
        .put_bucket_versioning_on_admitted_route(&admission, &versioning_request)
        .unwrap();
    assert_eq!(
        coord
            .get_bucket_versioning_on_admitted_route(&admission, &versioning_request.bucket)
            .unwrap(),
        BucketVersioningState::Enabled
    );
    drop(admission);

    let acl_request = PutBucketAclRequest {
        bucket: bucket_request_with_expected_owner("acl", test_requester(), None),
        acl: PutBucketAclInput::Canned(BucketAcl::PublicRead),
        policy_context: PutObjectPolicyContext::default()
            .with_default_canned_acl(Some("public-read")),
    };
    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    let baseline_acl = coord
        .get_bucket_acl_on_admitted_route(&admission, &acl_request.bucket)
        .unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .put_bucket_acl_on_admitted_route(&admission, &acl_request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .get_bucket_acl_on_admitted_route(&admission, &acl_request.bucket)
            .unwrap(),
        baseline_acl
    );
    coord
        .put_bucket_acl_on_admitted_route(&admission, &acl_request)
        .unwrap();
    let updated_acl = coord
        .get_bucket_acl_on_admitted_route(&admission, &acl_request.bucket)
        .unwrap();
    assert!(Coordinator::acl_grants_public_read(&updated_acl.acl_grants));
}

#[test]
fn pending_bucket_mutation_requires_each_principal_to_be_authorized_before_adoption() {
    let tmp = test_util::tempdir();
    let storage = open_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage),
    );
    let owner = AccountIdentity::from_principal("arn:aws:iam::111122223333:user/owner");
    let allowed = AccountIdentity::from_principal("arn:aws:iam::444455556666:user/allowed");
    let denied = AccountIdentity::from_principal("arn:aws:iam::777788889999:user/denied");
    let bucket = trusted_bucket_name("cross-principal-pending-adoption");
    coord
        .create_bucket(&CreateBucketRequest {
            name: bucket.clone(),
            requester: Requester::authenticated(owner.clone()),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap();
    let policy = format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"{}"}},"Action":"s3:PutBucketVersioning","Resource":"arn:aws:s3:::{}"}}]}}"#,
        allowed.principal(),
        bucket.as_str(),
    );
    coord
        .put_bucket_policy(&PutBucketPolicyRequest {
            bucket: bucket_request_with_expected_owner(
                bucket.as_str(),
                Requester::authenticated(owner.clone()),
                None,
            ),
            config: &policy,
            confirm_remove_self_bucket_access: false,
        })
        .unwrap();

    let published_generation = leave_published_versioning_command_pending(
        &coord,
        &storage,
        &bucket,
        Requester::authenticated(owner),
    );
    let denied_result = coord.put_bucket_versioning(&PutBucketVersioningRequest {
        bucket: bucket_request_with_expected_owner(
            bucket.as_str(),
            Requester::authenticated(denied),
            None,
        ),
        state: BucketVersioningState::Enabled,
    });
    assert!(matches!(denied_result, Err(ServerError::AccessDenied)));
    assert!(
        storage
            .test_observe_bucket_delete_progress(&bucket)
            .unwrap()
            .has_pending_metadata_command,
        "denied requester must not drain or adopt the pending command"
    );
    assert_eq!(
        storage
            .head_bucket_info(&bucket)
            .unwrap()
            .bucket_execution_generation,
        published_generation
    );

    coord
        .put_bucket_versioning(&PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner(
                bucket.as_str(),
                Requester::authenticated(allowed),
                None,
            ),
            state: BucketVersioningState::Enabled,
        })
        .unwrap();
    assert!(
        !storage
            .test_observe_bucket_delete_progress(&bucket)
            .unwrap()
            .has_pending_metadata_command,
        "independently authorized requester should finish exact pending mutation"
    );
    assert_eq!(
        storage
            .head_bucket_info(&bucket)
            .unwrap()
            .bucket_execution_generation,
        published_generation,
        "adoption must not allocate a second bucket mutation generation"
    );
}

#[test]
fn pending_bucket_mutation_authorizes_each_credential_profile_for_the_same_principal() {
    let tmp = test_util::tempdir();
    let storage = open_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage),
    );
    let owner = AccountIdentity::from_principal("arn:aws:iam::111122223333:user/owner");
    let operator = AccountIdentity::from_principal("arn:aws:iam::111122223333:user/operator");
    let bucket = trusted_bucket_name("credential-profile-pending-adoption");
    coord
        .create_bucket(&CreateBucketRequest {
            name: bucket.clone(),
            requester: Requester::authenticated(owner.clone()),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap();

    let published_generation = leave_published_versioning_command_pending(
        &coord,
        &storage,
        &bucket,
        Requester::authenticated(owner),
    );
    let standard_result = coord.put_bucket_versioning(&PutBucketVersioningRequest {
        bucket: bucket_request_with_expected_owner(
            bucket.as_str(),
            Requester::authenticated(operator.clone()),
            None,
        ),
        state: BucketVersioningState::Enabled,
    });
    assert!(matches!(standard_result, Err(ServerError::AccessDenied)));
    assert!(
        storage
            .test_observe_bucket_delete_progress(&bucket)
            .unwrap()
            .has_pending_metadata_command,
        "denied credential profile must not drain or adopt the pending command"
    );

    coord
        .put_bucket_versioning(&PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner(
                bucket.as_str(),
                Requester::authenticated_owner_account_admin(operator),
                None,
            ),
            state: BucketVersioningState::Enabled,
        })
        .unwrap();
    assert!(
        !storage
            .test_observe_bucket_delete_progress(&bucket)
            .unwrap()
            .has_pending_metadata_command,
        "authorized credential profile should finish exact pending mutation"
    );
    assert_eq!(
        storage
            .head_bucket_info(&bucket)
            .unwrap()
            .bucket_execution_generation,
        published_generation,
        "credential change must not become part of storage mutation identity"
    );
}

#[test]
fn create_bucket_expires_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let request = CreateBucketRequest {
        name: trusted_bucket_name("late-create"),
        requester: test_requester(),
        namespace: BucketNamespace::Global,
        acl: CreateBucketAcl::DefaultPrivate,
        ownership: BucketObjectOwnership::BucketOwnerEnforced,
        object_lock_enabled: false,
    };
    let clock = storage::test_support::test_time_override_guard(1_000);

    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook =
        cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(move || {
            hook_clock.set(4_500)
        }));
    let error = coord
        .create_bucket_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(hook);
    drop(admission);

    clock.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert!(!coord
        .bucket_exists_on_admitted_route(&admission, &request.name)
        .unwrap());
    coord
        .create_bucket_on_admitted_route(&admission, &request)
        .unwrap();
    assert!(coord
        .bucket_exists_on_admitted_route(&admission, &request.name)
        .unwrap());
}

#[test]
fn delete_bucket_expires_at_drain_and_pending_install_effect_boundaries() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    for bucket in ["delete-drain", "delete-mark"] {
        coord
            .create_bucket_for_owner("default-owner", bucket, false)
            .unwrap();
    }
    let clock = storage::test_support::test_time_override_guard(1_000);

    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(trusted_bucket_name("delete-drain")),
        before_begin_bucket_delete_drain: Some(Arc::new(move || hook_clock.set(4_500))),
        ..BucketScopedTestHooks::default()
    });
    let request = bucket_request_with_expected_owner("delete-drain", test_requester(), None);
    let error = coord
        .delete_bucket_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    drop(hook);
    drop(admission);
    let progress = cluster
        .test_observe_bucket_delete_progress(&trusted_bucket_name("delete-drain"))
        .unwrap();
    assert_eq!(progress.bucket_state, Some(BucketState::Active));
    assert!(!progress.has_durable_write_drain);
    assert!(!progress.has_pending_metadata_command);

    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    let hook_clock = clock.control();
    let hook = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(trusted_bucket_name("delete-mark")),
        after_begin_bucket_delete_drain: Some(Arc::new(move || hook_clock.set(4_500))),
        ..BucketScopedTestHooks::default()
    });
    let request = bucket_request_with_expected_owner("delete-mark", test_requester(), None);
    let error = coord
        .delete_bucket_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown), "{error:?}");
    drop(hook);
    drop(admission);
    let progress = cluster
        .test_observe_bucket_delete_progress(&trusted_bucket_name("delete-mark"))
        .unwrap();
    assert_eq!(progress.bucket_state, Some(BucketState::Active));
    assert!(progress.has_durable_write_drain);
    assert!(!progress.has_pending_metadata_command);
}

#[test]
fn object_delete_mutations_expire_at_pending_install_effect_boundary() {
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&initial));
    for bucket in ["unversioned", "versioned", "batch"] {
        initial_coord
            .create_bucket_for_owner("default-owner", bucket, false)
            .unwrap();
    }
    put_bucket_versioning_test(
        &initial_coord,
        "versioned",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();
    for (bucket, key) in [
        ("unversioned", "key"),
        ("versioned", "key"),
        ("batch", "first"),
        ("batch", "second"),
    ] {
        test_helpers::put_object(
            &initial_coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: format!("{bucket}/{key}").as_bytes(),
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let clock = storage::test_support::test_time_override_guard(1_000);
    let cluster = initial;
    let coord = initial_coord;

    for bucket in ["unversioned", "versioned"] {
        clock.set(1_000);
        cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
        let admission = coord.admit_storage_route_for_request().unwrap();
        cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
        let baseline = coord
            .get_object_on_admitted_route(
                &admission,
                &GetObjectRequest {
                    object: object_version_request_with_expected_owner(
                        bucket,
                        "key",
                        None,
                        test_requester(),
                        None,
                    ),
                    cond: NO_READ,
                    sse_customer: None,
                },
            )
            .unwrap();
        let delete_condition = DeleteCondition::IfMatch(baseline.etag.into());
        let hook_clock = clock.control();
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_for_hook = Arc::clone(&hook_calls);
        let hook = cluster.test_install_before_metadata_command_pending_install_hook(Arc::new(
            move || {
                hook_calls_for_hook.fetch_add(1, Ordering::SeqCst);
                hook_clock.set(4_500);
            },
        ));
        let request = DeleteObjectRequest {
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_requester(),
                None,
            ),
            bypass_governance: false,
            cond: &delete_condition,
        };
        let result = coord.delete_object_on_admitted_route(&admission, &request);
        let hook_call_count = hook_calls.load(Ordering::SeqCst);
        assert!(hook_call_count > 0, "{bucket}");
        let admission_error = admission.require_valid_now().unwrap_err();
        let error = result.err().unwrap_or_else(|| {
            panic!(
                "{bucket} unexpectedly succeeded after {hook_call_count} hook calls; admission: {admission_error:?}"
            )
        });
        assert!(matches!(error, ServerError::SlowDown), "{error:?}");
        drop(hook);
        drop(admission);

        clock.set(1_000);
        let fresh_admission = coord.admit_storage_route_for_request().unwrap();
        let current = coord
            .get_object_on_admitted_route(
                &fresh_admission,
                &GetObjectRequest {
                    object: object_version_request_with_expected_owner(
                        bucket,
                        "key",
                        None,
                        test_requester(),
                        None,
                    ),
                    cond: NO_READ,
                    sse_customer: None,
                },
            )
            .unwrap();
        assert_eq!(
            current.body.read_all().unwrap(),
            format!("{bucket}/key").as_bytes()
        );
    }

    let entries = [
        DeleteEntry {
            key: trusted_object_key("first"),
            version_id: None,
            cond: DeleteCondition::None,
        },
        DeleteEntry {
            key: trusted_object_key("second"),
            version_id: None,
            cond: DeleteCondition::None,
        },
    ];

    clock.set(1_000);
    cluster.test_store_route_map_lease(RouteMapValidity::until_ms(5_000).unwrap(), Some(4_000));
    let hook_clock = clock.control();
    let hook_cluster = Arc::clone(&cluster);
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls_for_hook = Arc::clone(&hook_calls);
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("batch".to_string(), "first".to_string())),
        after_object_segments_delete_metadata: Some(Arc::new(move || {
            assert_eq!(hook_calls_for_hook.fetch_add(1, Ordering::SeqCst), 0);
            hook_clock.set(4_500);
            hook_cluster.test_store_route_map_lease(
                RouteMapValidity::until_ms(10_000).unwrap(),
                Some(9_000),
            );
        })),
        ..ReclamationTestHooks::default()
    });
    let result = coord
        .delete_objects(&DeleteObjectsRequest {
            bucket: bucket_request_with_expected_owner("batch", test_requester(), None),
            entries: &entries,
            bypass_governance: false,
        })
        .unwrap();
    assert_eq!(hook_calls.load(Ordering::SeqCst), 1);
    assert_eq!(result.deleted.len(), 2);
    assert!(result.errors.is_empty(), "{:?}", result.errors);
}

#[test]
fn delete_objects_allows_content_changing_route_publication_between_entries() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("delete-objects-first-entry-before-metadata-apply");

    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, route_handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            route_handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", "batch-publication", false)
        .unwrap();
    for key in ["first", "second"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(
                    "batch-publication",
                    key,
                    test_requester(),
                    None,
                ),
                data: key.as_bytes(),
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let first_gate = DeterministicFaultGate::new(TOKEN);
    let _first_gate_release = first_gate.release_on_drop();
    let entry_calls = Arc::new(AtomicUsize::new(0));
    let second_saw_published_map = Arc::new(AtomicBool::new(false));

    let (delete_result_tx, delete_result_rx) = mpsc::channel();
    let delete_coord = Arc::clone(&coord);
    let first_gate_for_delete = Arc::clone(&first_gate);
    let entry_calls_for_delete = Arc::clone(&entry_calls);
    let second_saw_published_map_for_delete = Arc::clone(&second_saw_published_map);
    let runtime_handle_for_delete = runtime_handle.clone();
    let initial_for_delete = Arc::clone(&initial);
    let delete_thread = thread::spawn(move || {
        let entries = [
            DeleteEntry {
                key: trusted_object_key("first"),
                version_id: None,
                cond: DeleteCondition::None,
            },
            DeleteEntry {
                key: trusted_object_key("second"),
                version_id: None,
                cond: DeleteCondition::None,
            },
        ];
        let result = delete_coord.delete_objects_with_before_entry_test_hook(
            &DeleteObjectsRequest {
                bucket: bucket_request_with_expected_owner(
                    "batch-publication",
                    test_requester(),
                    None,
                ),
                entries: &entries,
                bypass_governance: false,
            },
            |index| {
                assert_eq!(entry_calls_for_delete.fetch_add(1, Ordering::SeqCst), index);
                match index {
                    0 => {
                        assert!(Arc::ptr_eq(
                            &runtime_handle_for_delete.current(),
                            &initial_for_delete
                        ));
                        first_gate_for_delete.wait_at(TOKEN);
                    }
                    1 => {
                        assert!(
                            !Arc::ptr_eq(&runtime_handle_for_delete.current(), &initial_for_delete),
                            "entry two must not begin until the queued route publication completes"
                        );
                        second_saw_published_map_for_delete.store(true, Ordering::SeqCst);
                    }
                    _ => unreachable!("the request has exactly two entries"),
                }
            },
        );
        let _ = delete_result_tx.send(result);
    });

    first_gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let publication_complete = Arc::new(AtomicBool::new(false));
    let publication_complete_for_thread = Arc::clone(&publication_complete);
    let publishing_handle = runtime_handle.clone();
    let publication_thread = thread::spawn(move || {
        install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
        publication_complete_for_thread.store(true, Ordering::SeqCst);
    });
    route_handle.test_wait_until_route_publication_is_pending();
    assert!(!publication_complete.load(Ordering::SeqCst));

    first_gate.release();
    let result = delete_result_rx
        .recv_timeout(TEST_EVENT_TIMEOUT)
        .expect("batch delete did not yield to the queued route publication")
        .unwrap();
    assert_eq!(result.deleted.len(), 2);
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(entry_calls.load(Ordering::SeqCst), 2);
    assert!(second_saw_published_map.load(Ordering::SeqCst));
    assert!(publication_complete.load(Ordering::SeqCst));
    delete_thread.join().unwrap();
    publication_thread.join().unwrap();
}

#[test]
fn object_body_reads_recheck_admission_before_retaining_payload_authority() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&initial));
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"admitted-payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let time = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
    let hook_time = time.control();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "key".to_string())),
        after_object_read_snapshot: Some(Arc::new(move || hook_time.set(6_000))),
        ..ReclamationTestHooks::default()
    });
    let object = || {
        object_version_request_with_expected_owner("bucket", "key", None, test_requester(), None)
    };

    time.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(5_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    let error = coord
        .get_object_on_admitted_route(
            &admission,
            &GetObjectRequest {
                object: object(),
                cond: NO_READ,
                sse_customer: None,
            },
        )
        .unwrap_err()
        .into_full_read_error();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(admission);

    time.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(5_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    let error = coord
        .get_object_part_on_admitted_route(
            &admission,
            &GetObjectPartRequest {
                object: object(),
                part_number: 1,
                cond: NO_READ,
                sse_customer: None,
            },
        )
        .unwrap_err()
        .into_server_error();
    assert_pressure_evidence(&error, "store_topology_failure");
    drop(admission);

    time.set(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(5_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    let error = coord
        .get_object_range_on_admitted_route(
            &admission,
            &GetObjectRangeRequest {
                object: object(),
                range: ByteRange::Range { start: 0, end: 3 },
                cond: NO_READ,
                sse_customer: None,
            },
        )
        .unwrap_err()
        .into_server_error();
    assert_pressure_evidence(&error, "store_topology_failure");
}

#[test]
fn head_bucket_warm_policy_cache_uses_loaded_identity_and_captured_deadline() {
    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&cluster));
    let bucket = "head-bucket-admitted-policy-cache";
    let requester = test_requester();

    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        requester.clone(),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &coord,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::head-bucket-admitted-policy-cache"}]}"#,
        requester.clone(),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "key", requester.clone(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                requester.clone(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let cached = coord
        .get_bucket_fast_path(&bucket_name)
        .expect("HeadObject should warm the parsed bucket-policy cache");
    assert!(matches!(
        cached.policy,
        storage::BucketFastPathPolicy::Loaded(_)
    ));
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    let admission = storage::clock::with_time_override(1_000, || {
        cluster.test_store_route_map_validity(RouteMapValidity::until_ms(5_000).unwrap());
        coord.admit_storage_route_for_request().unwrap()
    });
    storage::clock::with_time_override(1_000, || {
        cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    });

    let _identity_load_error_guard =
        install_bucket_fast_path_identity_load_error_test_hook(bucket.to_string());
    storage::clock::with_time_override(4_000, || {
        coord
            .head_bucket_on_admitted_route(
                &admission,
                &bucket_request_with_expected_owner(bucket, requester.clone(), None),
            )
            .unwrap();
    });
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "request-scoped policy-cache validation must not perform the raw identity lookup"
    );

    storage::clock::with_time_override(6_000, || {
        cluster.head_bucket_info(&bucket_name).unwrap();
        let error = coord
            .head_bucket_on_admitted_route(
                &admission,
                &bucket_request_with_expected_owner(bucket, requester, None),
            )
            .unwrap_err();
        assert_pressure_evidence(&error, "store_topology_failure");
    });
}

#[test]
fn object_snapshot_route_rechecks_deadline_after_warm_bucket_fast_path() {
    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&cluster));
    let bucket = "object-read-admitted-fast-path";
    let requester = test_requester();

    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        requester.clone(),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "key", requester.clone(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let request = GetObjectRequest {
        object: object_version_request_with_expected_owner(bucket, "key", None, requester, None),
        cond: NO_READ,
        sse_customer: None,
    };

    coord.head_object(&request).unwrap();
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&trusted_bucket_name(bucket)),
        Some(true)
    );

    let clock = storage::test_support::test_time_override_guard(1_000);
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(5_000).unwrap());
    let admission = coord.admit_storage_route_for_request().unwrap();
    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    coord
        .head_object_on_admitted_route(&admission, &request)
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let key = trusted_object_key("key");
    let route = admission
        .active_object_read_route(
            &bucket_name,
            &key,
            None,
            storage::ObjectReadSnapshotMode::MetadataOnly,
        )
        .unwrap();
    clock.set(6_000);
    let metadata_error = route.load_object_if(|_| Ok::<(), ()>(())).unwrap_err();
    assert_eq!(
        metadata_error.kind(),
        storage::ObjectReadFailureKind::RetryableConvergence
    );
    assert_eq!(
        metadata_error.diagnostic_cause_label(),
        "store_topology_failure"
    );
    clock.set(1_000);

    let action_clock = clock.control();
    let snapshot_error = route
        .load_object_read_snapshot_if(move |_| {
            action_clock.set(6_000);
            Ok::<(), ()>(())
        })
        .unwrap_err();
    assert_eq!(
        snapshot_error.kind(),
        storage::ObjectReadFailureKind::RetryableConvergence
    );
    assert_eq!(
        snapshot_error.diagnostic_cause_label(),
        "store_topology_failure"
    );
    clock.set(1_000);

    let hook_clock = clock.control();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: None,
        after_policy_fast_path_hit: Some(Arc::new(move || hook_clock.set(6_000))),
    });
    let error = coord
        .head_object_on_admitted_route(&admission, &request)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
    cluster
        .head_bucket_info(&trusted_bucket_name(bucket))
        .expect("the renewed raw route should remain valid after admitted authority expires");
}

#[test]
fn bucket_metadata_reads_reject_admission_from_an_unrelated_coordinator() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let local_handle = test_storage_route_handle(Arc::clone(&cluster));
    let foreign_handle = test_storage_route_handle(Arc::clone(&cluster));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));

    create_bucket_for_owner_with_flags(
        &foreign,
        "default-owner",
        &CanonicalUserId::from_principal("default-owner"),
        "bucket",
        false,
        false,
        true,
    )
    .unwrap();
    put_bucket_policy_test(
        &foreign,
        "bucket",
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"default-owner"},"Action":["s3:GetBucketPolicy","s3:GetBucketPolicyStatus"],"Resource":"arn:aws:s3:::bucket"}]}"#,
        test_requester(),
        None,
    )
    .unwrap();
    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();
    let request = bucket_request_with_expected_owner("bucket", test_requester(), None);
    foreign
        .list_buckets_on_admitted_route(
            &foreign_admission,
            &ListBucketsRequest {
                requester: test_requester(),
            },
        )
        .unwrap();
    foreign
        .head_bucket_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_location_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_versioning_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_object_lock_configuration_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_encryption_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_cors_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_tags_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_abac_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_lifecycle_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_public_access_block_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_ownership_controls_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_acl_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_policy_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .get_bucket_policy_status_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .list_objects_v2_on_admitted_route(
            &foreign_admission,
            &ListObjectsV2Request {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
                prefix: None,
                delimiter: None,
                continuation_token: None,
                max_keys: 100,
                requested_max_keys: Some(100),
            },
        )
        .unwrap();
    foreign
        .list_object_versions_on_admitted_route(
            &foreign_admission,
            &ListObjectVersionsRequest {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
                prefix: None,
                delimiter: None,
                key_marker: None,
                version_id_marker: None,
                max_keys: 100,
                requested_max_keys: Some(100),
            },
        )
        .unwrap();
    foreign
        .list_multipart_uploads_on_admitted_route(
            &foreign_admission,
            &ListMultipartUploadsRequest {
                bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
                prefix: None,
                delimiter: None,
                key_marker: None,
                upload_id_marker: None,
                max_uploads: 100,
            },
        )
        .unwrap();
    let baseline_cors_request = PutBucketConfigRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://baseline.example</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>",
    };
    let baseline_tags_request = PutBucketTagsRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        tags: bucket_tag_set("<Tagging><TagSet><Tag><Key>domain</Key><Value>baseline</Value></Tag></TagSet></Tagging>"),
    };
    let baseline_lifecycle_request = PutBucketConfigRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: "<LifecycleConfiguration><Rule><ID>domain-baseline</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
    };
    let baseline_versioning_request = PutBucketVersioningRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        state: BucketVersioningState::Enabled,
    };
    let baseline_object_lock_request = PutBucketObjectLockConfigurationRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketObjectLockConfigurationUpdate {
            object_lock_enabled: Some(true),
            default_retention: Some(ObjectLockDefaultRetention {
                mode: ObjectLockMode::Governance,
                period: s3_types::RetentionPeriod::days(1).unwrap(),
            }),
        },
    };
    let baseline_encryption_request = PutBucketEncryptionRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketEncryptionConfig {
            default_encryption: Some(ManagedEncryptionAlgorithm::Aes256),
            sse_c_blocked: true,
        },
    };
    let baseline_abac_request = PutBucketAbacRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        enabled: true,
    };
    let baseline_public_access_block_request = PutBucketPublicAccessBlockRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: PublicAccessBlockConfig::default(),
    };
    let baseline_ownership_controls_request = PutBucketOwnershipControlsRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketOwnershipControls {
            object_ownership: BucketObjectOwnership::BucketOwnerPreferred,
        },
    };
    let baseline_bucket_acl_request = PutBucketAclRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        acl: PutBucketAclInput::Canned(BucketAcl::PublicRead),
        policy_context: PutObjectPolicyContext::default()
            .with_default_canned_acl(Some("public-read")),
    };
    foreign
        .put_bucket_cors_on_admitted_route(&foreign_admission, &baseline_cors_request)
        .unwrap();
    foreign
        .put_bucket_tags_on_admitted_route(&foreign_admission, &baseline_tags_request)
        .unwrap();
    foreign
        .put_bucket_lifecycle_on_admitted_route(&foreign_admission, &baseline_lifecycle_request)
        .unwrap();
    foreign
        .put_bucket_versioning_on_admitted_route(&foreign_admission, &baseline_versioning_request)
        .unwrap();
    foreign
        .put_bucket_object_lock_configuration_on_admitted_route(
            &foreign_admission,
            &baseline_object_lock_request,
        )
        .unwrap();
    foreign
        .put_bucket_encryption_on_admitted_route(&foreign_admission, &baseline_encryption_request)
        .unwrap();
    foreign
        .put_bucket_public_access_block_on_admitted_route(
            &foreign_admission,
            &baseline_public_access_block_request,
        )
        .unwrap();
    foreign
        .put_bucket_ownership_controls_on_admitted_route(
            &foreign_admission,
            &baseline_ownership_controls_request,
        )
        .unwrap();
    foreign
        .put_bucket_acl_on_admitted_route(&foreign_admission, &baseline_bucket_acl_request)
        .unwrap();
    foreign
        .put_bucket_abac_on_admitted_route(&foreign_admission, &baseline_abac_request)
        .unwrap();
    let baseline_cors = foreign
        .get_bucket_cors_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_tags = foreign
        .get_bucket_tags_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_lifecycle = foreign
        .get_bucket_lifecycle_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_policy = foreign
        .get_bucket_policy_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_versioning = foreign
        .get_bucket_versioning_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_object_lock = foreign
        .get_bucket_object_lock_configuration_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_encryption = foreign
        .get_bucket_encryption_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_abac = foreign
        .get_bucket_abac_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_public_access_block = foreign
        .get_bucket_public_access_block_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_ownership_controls = foreign
        .get_bucket_ownership_controls_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let baseline_bucket_acl = foreign
        .get_bucket_acl_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let rejected_cors_request = PutBucketConfigRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: "<CORSConfiguration><CORSRule><AllowedOrigin>https://rejected.example</AllowedOrigin><AllowedMethod>PUT</AllowedMethod></CORSRule></CORSConfiguration>",
    };
    let rejected_tags_request = PutBucketTagsRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        tags: bucket_tag_set("<Tagging><TagSet><Tag><Key>domain</Key><Value>rejected</Value></Tag></TagSet></Tagging>"),
    };
    let rejected_lifecycle_request = PutBucketConfigRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: "<LifecycleConfiguration><Rule><ID>domain-rejected</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>2</Days></Expiration></Rule></LifecycleConfiguration>",
    };
    let rejected_policy_request = PutBucketPolicyRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"default-owner"},"Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket"}]}"#,
        confirm_remove_self_bucket_access: false,
    };
    let rejected_create_request = CreateBucketRequest {
        name: trusted_bucket_name("foreign-domain-create"),
        requester: test_requester(),
        namespace: BucketNamespace::Global,
        acl: CreateBucketAcl::DefaultPrivate,
        ownership: BucketObjectOwnership::BucketOwnerEnforced,
        object_lock_enabled: false,
    };
    let rejected_object_lock_request = PutBucketObjectLockConfigurationRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketObjectLockConfigurationUpdate {
            object_lock_enabled: Some(true),
            default_retention: Some(ObjectLockDefaultRetention {
                mode: ObjectLockMode::Compliance,
                period: s3_types::RetentionPeriod::days(2).unwrap(),
            }),
        },
    };
    let rejected_encryption_request = PutBucketEncryptionRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketEncryptionConfig::default(),
    };
    let rejected_abac_request = PutBucketAbacRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        enabled: false,
    };
    let rejected_public_access_block_request = PutBucketPublicAccessBlockRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: PublicAccessBlockConfig {
            block_public_acls: true,
            ignore_public_acls: true,
            block_public_policy: true,
            restrict_public_buckets: true,
        },
    };
    let rejected_ownership_controls_request = PutBucketOwnershipControlsRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        config: BucketOwnershipControls {
            object_ownership: BucketObjectOwnership::ObjectWriter,
        },
    };
    let rejected_bucket_acl_request = PutBucketAclRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        acl: PutBucketAclInput::Canned(BucketAcl::Private),
        policy_context: PutObjectPolicyContext::default().with_default_canned_acl(Some("private")),
    };
    let control_request = BucketTagControlRequest {
        bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
    };
    let control_request_tags = vec![("domain".to_string(), "rejected".to_string())];
    let put_control_request = PutBucketTagControlRequest {
        control: BucketTagControlRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        },
        tags: rejected_tags_request.tags.clone(),
        request_tags: &control_request_tags,
    };
    let put_untag_control_request = PutBucketTagsForUntagResourceRequest {
        control: BucketTagControlRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        },
        tags: rejected_tags_request.tags.clone(),
        request_tags: &control_request_tags,
    };
    let delete_untag_control_request = UntagBucketTagControlRequest {
        control: BucketTagControlRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
        },
        request_tags: &control_request_tags,
    };

    for (operation, result) in [
        (
            "CreateBucket",
            local.create_bucket_on_admitted_route(&foreign_admission, &rejected_create_request),
        ),
        (
            "DeleteBucket",
            local.delete_bucket_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "ListBuckets",
            local
                .list_buckets_on_admitted_route(
                    &foreign_admission,
                    &ListBucketsRequest {
                        requester: test_requester(),
                    },
                )
                .map(|_| ()),
        ),
        (
            "HeadBucket",
            local
                .head_bucket_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketLocation",
            local.get_bucket_location_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "GetBucketVersioning",
            local
                .get_bucket_versioning_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketObjectLockConfiguration",
            local
                .get_bucket_object_lock_configuration_on_admitted_route(
                    &foreign_admission,
                    &request,
                )
                .map(|_| ()),
        ),
        (
            "GetBucketEncryption",
            local
                .get_bucket_encryption_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketCors",
            local
                .get_bucket_cors_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketTagging",
            local
                .get_bucket_tags_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketAbac",
            local
                .get_bucket_abac_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketLifecycle",
            local
                .get_bucket_lifecycle_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketPublicAccessBlock",
            local
                .get_bucket_public_access_block_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketOwnershipControls",
            local
                .get_bucket_ownership_controls_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketAcl",
            local
                .get_bucket_acl_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketPolicy",
            local
                .get_bucket_policy_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "GetBucketPolicyStatus",
            local
                .get_bucket_policy_status_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "ListObjectsV2",
            local
                .list_objects_v2_on_admitted_route(
                    &foreign_admission,
                    &ListObjectsV2Request {
                        bucket: bucket_request_with_expected_owner(
                            "bucket",
                            test_requester(),
                            None,
                        ),
                        prefix: None,
                        delimiter: None,
                        continuation_token: None,
                        max_keys: 100,
                        requested_max_keys: Some(100),
                    },
                )
                .map(|_| ()),
        ),
        (
            "ListObjectVersions",
            local
                .list_object_versions_on_admitted_route(
                    &foreign_admission,
                    &ListObjectVersionsRequest {
                        bucket: bucket_request_with_expected_owner(
                            "bucket",
                            test_requester(),
                            None,
                        ),
                        prefix: None,
                        delimiter: None,
                        key_marker: None,
                        version_id_marker: None,
                        max_keys: 100,
                        requested_max_keys: Some(100),
                    },
                )
                .map(|_| ()),
        ),
        (
            "ListMultipartUploads",
            local
                .list_multipart_uploads_on_admitted_route(
                    &foreign_admission,
                    &ListMultipartUploadsRequest {
                        bucket: bucket_request_with_expected_owner(
                            "bucket",
                            test_requester(),
                            None,
                        ),
                        prefix: None,
                        delimiter: None,
                        key_marker: None,
                        upload_id_marker: None,
                        max_uploads: 100,
                    },
                )
                .map(|_| ()),
        ),
        (
            "PutBucketCors",
            local.put_bucket_cors_on_admitted_route(&foreign_admission, &rejected_cors_request),
        ),
        (
            "DeleteBucketCors",
            local.delete_bucket_cors_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketTagging",
            local.put_bucket_tags_on_admitted_route(&foreign_admission, &rejected_tags_request),
        ),
        (
            "DeleteBucketTagging",
            local.delete_bucket_tags_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketLifecycle",
            local.put_bucket_lifecycle_on_admitted_route(
                &foreign_admission,
                &rejected_lifecycle_request,
            ),
        ),
        (
            "DeleteBucketLifecycle",
            local.delete_bucket_lifecycle_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketPolicy",
            local.put_bucket_policy_on_admitted_route(&foreign_admission, &rejected_policy_request),
        ),
        (
            "DeleteBucketPolicy",
            local.delete_bucket_policy_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketVersioning",
            local.put_bucket_versioning_on_admitted_route(
                &foreign_admission,
                &baseline_versioning_request,
            ),
        ),
        (
            "PutBucketObjectLockConfiguration",
            local.put_bucket_object_lock_configuration_on_admitted_route(
                &foreign_admission,
                &rejected_object_lock_request,
            ),
        ),
        (
            "PutBucketEncryption",
            local.put_bucket_encryption_on_admitted_route(
                &foreign_admission,
                &rejected_encryption_request,
            ),
        ),
        (
            "DeleteBucketEncryption",
            local.delete_bucket_encryption_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketAbac",
            local.put_bucket_abac_on_admitted_route(&foreign_admission, &rejected_abac_request),
        ),
        (
            "PutBucketPublicAccessBlock",
            local.put_bucket_public_access_block_on_admitted_route(
                &foreign_admission,
                &rejected_public_access_block_request,
            ),
        ),
        (
            "DeleteBucketPublicAccessBlock",
            local.delete_bucket_public_access_block_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketOwnershipControls",
            local.put_bucket_ownership_controls_on_admitted_route(
                &foreign_admission,
                &rejected_ownership_controls_request,
            ),
        ),
        (
            "DeleteBucketOwnershipControls",
            local.delete_bucket_ownership_controls_on_admitted_route(&foreign_admission, &request),
        ),
        (
            "PutBucketAcl",
            local
                .put_bucket_acl_on_admitted_route(&foreign_admission, &rejected_bucket_acl_request),
        ),
        (
            "ListTagsForResource",
            local
                .get_bucket_tags_for_control_action_on_admitted_route(
                    &foreign_admission,
                    &control_request,
                    &[],
                    BucketTagControlAction::ListTagsForResource,
                )
                .map(|_| ()),
        ),
        (
            "TagResource",
            local.put_bucket_tags_for_tag_resource_on_admitted_route(
                &foreign_admission,
                &put_control_request,
            ),
        ),
        (
            "UntagResourcePut",
            local.put_bucket_tags_for_untag_resource_on_admitted_route(
                &foreign_admission,
                &put_untag_control_request,
            ),
        ),
        (
            "UntagResourceDelete",
            local.delete_bucket_tags_for_untag_resource_on_admitted_route(
                &foreign_admission,
                &delete_untag_control_request,
            ),
        ),
    ] {
        let error = result.expect_err(operation);
        assert_unclassified_busy_evidence(&error, "store_topology_failure");
    }
    assert!(!foreign
        .bucket_exists_on_admitted_route(&foreign_admission, &rejected_create_request.name)
        .unwrap());
    foreign
        .create_bucket_on_admitted_route(&foreign_admission, &rejected_create_request)
        .unwrap();
    assert!(foreign
        .bucket_exists_on_admitted_route(&foreign_admission, &rejected_create_request.name)
        .unwrap());
    assert_eq!(
        foreign
            .get_bucket_cors_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_cors
    );
    assert_eq!(
        foreign
            .get_bucket_tags_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_tags
    );
    assert_eq!(
        foreign
            .get_bucket_lifecycle_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_lifecycle
    );
    assert_eq!(
        foreign
            .get_bucket_policy_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_policy
    );
    assert_eq!(
        foreign
            .get_bucket_versioning_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_versioning
    );
    assert_eq!(
        foreign
            .get_bucket_object_lock_configuration_on_admitted_route(&foreign_admission, &request,)
            .unwrap(),
        baseline_object_lock
    );
    assert_eq!(
        foreign
            .get_bucket_encryption_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_encryption
    );
    assert_eq!(
        foreign
            .get_bucket_abac_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_abac
    );
    assert_eq!(
        foreign
            .get_bucket_public_access_block_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_public_access_block
    );
    assert_eq!(
        foreign
            .get_bucket_ownership_controls_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_ownership_controls
    );
    assert_eq!(
        foreign
            .get_bucket_acl_on_admitted_route(&foreign_admission, &request)
            .unwrap(),
        baseline_bucket_acl
    );
}

#[test]
fn multipart_control_operations_reject_admission_from_an_unrelated_coordinator() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let local_handle = test_storage_route_handle(Arc::clone(&cluster));
    let foreign_handle = test_storage_route_handle(Arc::clone(&cluster));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));
    foreign
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &foreign,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "multipart-domain-source",
                test_requester(),
                None,
            ),
            data: b"multipart publication-domain canary",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let metadata = MetadataBlob::new();
    let request = CreateMultipartUploadRequest {
        object: object_request_with_expected_owner(
            "bucket",
            "foreign-domain-multipart",
            test_requester(),
            None,
        ),
        metadata: &metadata,
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        checksum: None,
        acl: NO_PUT_OBJECT_ACL.into(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::none(),
    };
    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();
    let error = local
        .create_multipart_upload_on_admitted_route(&foreign_admission, &request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    assert_eq!(
        storage::test_support::multipart_upload_count_for_bucket(
            &cluster,
            &trusted_bucket_name("bucket"),
        )
        .unwrap(),
        0
    );

    let created = foreign
        .create_multipart_upload_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    let upload_ids = storage::test_support::multipart_upload_ids_for_object(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("foreign-domain-multipart"),
    )
    .unwrap();
    assert_eq!(
        upload_ids.as_slice(),
        std::slice::from_ref(&created.upload_id)
    );

    let complete_preflight_request = multipart_object_request_with_expected_owner(
        "bucket",
        "foreign-domain-multipart",
        &created.upload_id,
        test_requester(),
        None,
    );
    let error = local
        .validate_complete_multipart_upload_target_on_admitted_route(
            &foreign_admission,
            &complete_preflight_request,
        )
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    foreign
        .validate_complete_multipart_upload_target_on_admitted_route(
            &foreign_admission,
            &complete_preflight_request,
        )
        .unwrap();
    let error = local
        .validate_in_progress_multipart_upload_target_on_admitted_route(
            &foreign_admission,
            &complete_preflight_request,
        )
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    foreign
        .validate_in_progress_multipart_upload_target_on_admitted_route(
            &foreign_admission,
            &complete_preflight_request,
        )
        .unwrap();

    let complete_request = CompleteMultipartUploadRequest {
        upload: complete_preflight_request,
        parts: &[],
        claimed_checksum: None,
        expected_object_size: None,
        cond: &WriteCondition::default(),
        sse_customer: None,
    };
    let error = local
        .complete_multipart_upload_on_admitted_route(&foreign_admission, &complete_request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    let error = foreign
        .complete_multipart_upload_on_admitted_route(&foreign_admission, &complete_request)
        .unwrap_err();
    assert!(
        matches!(error, ServerError::InvalidRequest { .. }),
        "{error:?}"
    );

    let list_request = ListPartsRequest {
        upload: multipart_object_request_with_expected_owner(
            "bucket",
            "foreign-domain-multipart",
            &created.upload_id,
            test_requester(),
            None,
        ),
        part_number_marker: None,
        max_parts: 1_000,
    };
    let error = local
        .list_parts_on_admitted_route(&foreign_admission, &list_request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    assert!(foreign
        .list_parts_on_admitted_route(&foreign_admission, &list_request)
        .unwrap()
        .parts
        .is_empty());

    let streamed_part_request = BeginStreamPartRequest {
        upload: multipart_object_request_with_expected_owner(
            "bucket",
            "foreign-domain-multipart",
            &created.upload_id,
            test_requester(),
            None,
        ),
        part_number: 2,
        policy_context: PutObjectPolicyContext::default(),
        sse_customer: None,
    };
    let error = local
        .begin_stream_part_on_admitted_route(&foreign_admission, &streamed_part_request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    assert_eq!(
        storage::test_support::stream_upload_session_count(&cluster).unwrap(),
        0
    );

    let streamed_part = foreign
        .begin_stream_part_on_admitted_route(&foreign_admission, &streamed_part_request)
        .unwrap();
    let streamed_part_body = b"ordinary streamed UploadPart domain canary";
    let append_request = AppendStreamPartRequest {
        bucket: trusted_bucket_name("bucket"),
        key: trusted_object_key("foreign-domain-multipart"),
        upload_id: &created.upload_id,
        session_id: &streamed_part.session_id,
        part_number: 2,
        segment_index: 0,
        data: streamed_part_body,
        sse_customer: None,
    };
    let error = local
        .append_stream_part_data_on_admitted_route(&foreign_admission, &append_request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    assert!(cluster
        .test_capture_stream_upload_payload(
            &append_request.bucket,
            &append_request.key,
            &streamed_part.session_id,
        )
        .unwrap()
        .is_empty());
    foreign
        .append_stream_part_data_on_admitted_route(&foreign_admission, &append_request)
        .unwrap();
    let finalize_request = || FinalizeStreamPartRequest {
        upload: multipart_object_request_with_expected_owner(
            "bucket",
            "foreign-domain-multipart",
            &created.upload_id,
            test_requester(),
            None,
        ),
        session_id: &streamed_part.session_id,
        part_number: 2,
        crc64: checksum::crc64::checksum(streamed_part_body),
        total_size: streamed_part_body.len() as u64,
        claimed_checksum: None,
        computed_checksum: None,
    };
    let error = local
        .finalize_stream_part_with_storage_admission(&foreign_admission, finalize_request())
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    foreign
        .finalize_stream_part_with_storage_admission(&foreign_admission, finalize_request())
        .unwrap();

    foreign
        .upload_part_copy_on_admitted_route(
            &foreign_admission,
            &UploadPartCopyRequest {
                source: copy_source("bucket", "multipart-domain-source", None),
                upload: multipart_object_request_with_expected_owner(
                    "bucket",
                    "foreign-domain-multipart",
                    &created.upload_id,
                    test_requester(),
                    None,
                ),
                part_number: 1,
                copy_source_range: None,
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                sse_customer: None,
            },
        )
        .unwrap();
    let error = local
        .upload_part_copy_on_admitted_route(
            &foreign_admission,
            &UploadPartCopyRequest {
                source: copy_source("bucket", "multipart-domain-source", None),
                upload: multipart_object_request_with_expected_owner(
                    "bucket",
                    "foreign-domain-multipart",
                    &created.upload_id,
                    test_requester(),
                    None,
                ),
                part_number: 3,
                copy_source_range: None,
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                sse_customer: None,
            },
        )
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    let parts = foreign
        .list_parts_on_admitted_route(&foreign_admission, &list_request)
        .unwrap()
        .parts;
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].part_number, 1);
    assert_eq!(parts[1].part_number, 2);

    let abort_request = multipart_object_request_with_expected_owner(
        "bucket",
        "foreign-domain-multipart",
        &created.upload_id,
        test_requester(),
        None,
    );
    let error = local
        .abort_multipart_upload_on_admitted_route(&foreign_admission, &abort_request)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    assert!(storage::test_support::multipart_upload_exists(
        &cluster,
        &trusted_bucket_name("bucket"),
        &trusted_object_key("foreign-domain-multipart"),
        &created.upload_id,
    )
    .unwrap());
    foreign
        .abort_multipart_upload_on_admitted_route(&foreign_admission, &abort_request)
        .unwrap();
}

#[test]
fn object_metadata_operations_reject_admission_from_an_unrelated_coordinator() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let local_handle = test_storage_route_handle(Arc::clone(&cluster));
    let foreign_handle = test_storage_route_handle(Arc::clone(&cluster));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));

    create_bucket_for_owner_with_flags(
        &foreign,
        "default-owner",
        &CanonicalUserId::from_principal("default-owner"),
        "bucket",
        false,
        false,
        true,
    )
    .unwrap();
    test_helpers::put_object(
        &foreign,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let request = GetObjectRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        cond: NO_READ,
        sse_customer: None,
    };
    let part_request = GetObjectPartRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        part_number: 1,
        cond: NO_READ,
        sse_customer: None,
    };
    let attributes_request = GetObjectAttributesRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        cond: NO_READ,
        want_parts: false,
        part_number_marker: None,
        max_parts: 1_000,
        sse_customer: None,
    };
    let metadata_request =
        object_version_request_with_expected_owner("bucket", "key", None, test_requester(), None);
    let delete_request = DeleteObjectRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        bypass_governance: false,
        cond: &DeleteCondition::None,
    };
    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();
    let canary_tags = object_tag_set(
        "<Tagging><TagSet><Tag><Key>domain</Key><Value>canary</Value></Tag></TagSet></Tagging>",
    );
    let put_tags_request = PutObjectTagsRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        tags: &canary_tags,
    };
    let baseline_retention = ObjectRetention::new(
        ObjectLockMode::Governance,
        Coordinator::current_unix_millis().unwrap() + 3_600_000,
    )
    .unwrap();
    let put_retention_request = PutObjectRetentionRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        retention: baseline_retention,
        bypass_governance: false,
    };
    let put_legal_hold_request = PutObjectLegalHoldRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        legal_hold: LegalHoldStatus::On,
    };
    let put_acl_request = PutObjectAclRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        acl: PutObjectAclInput::Canned(PutObjectAcl::Private),
        policy_context: PutObjectPolicyContext::default()
            .with_default_canned_acl(PutObjectAcl::Private.policy_condition_value()),
    };
    foreign
        .put_object_tags_on_admitted_route(&foreign_admission, &put_tags_request)
        .unwrap();
    foreign
        .put_object_retention_on_admitted_route(&foreign_admission, &put_retention_request)
        .unwrap();
    foreign
        .put_object_legal_hold_on_admitted_route(&foreign_admission, &put_legal_hold_request)
        .unwrap();
    foreign
        .put_object_acl_on_admitted_route(&foreign_admission, &put_acl_request)
        .unwrap();
    foreign
        .head_object_on_admitted_route(&foreign_admission, &request)
        .unwrap();
    foreign
        .head_object_part_on_admitted_route(&foreign_admission, &part_request)
        .unwrap();
    foreign
        .get_object_attributes_on_admitted_route(&foreign_admission, &attributes_request)
        .unwrap();
    foreign
        .get_object_tags_on_admitted_route(&foreign_admission, &metadata_request)
        .unwrap();
    let baseline_acl = foreign
        .get_object_acl_on_admitted_route(&foreign_admission, &metadata_request)
        .unwrap();
    foreign
        .get_object_retention_on_admitted_route(&foreign_admission, &metadata_request)
        .unwrap();
    foreign
        .get_object_legal_hold_on_admitted_route(&foreign_admission, &metadata_request)
        .unwrap();
    foreign
        .copy_object_on_admitted_route(
            &foreign_admission,
            &CopyObjectRequest {
                source: copy_source("bucket", "key", None),
                destination: object_request_with_expected_owner(
                    "bucket",
                    "copy-domain-canary",
                    test_requester(),
                    None,
                ),
                dst_condition: NO_WRITE,
                directive: MetadataDirective::Copy,
                website_redirect_location: None,
                tagging: TaggingDirective::Copy,
                acl: NO_PUT_OBJECT_ACL.into(),
                policy_context: PutObjectPolicyContext::default(),
                source_sse_customer: None,
                destination_encryption: WriteEncryptionRequest::none(),
                object_lock: ObjectLockState::default(),
            },
        )
        .unwrap();

    let rejected_tag_set = object_tag_set(
        "<Tagging><TagSet><Tag><Key>foreign</Key><Value>mutation</Value></Tag></TagSet></Tagging>",
    );
    let rejected_tags = PutObjectTagsRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        tags: &rejected_tag_set,
    };
    let rejected_retention = PutObjectRetentionRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        retention: ObjectRetention::new(
            ObjectLockMode::Governance,
            baseline_retention.retain_until_unix_millis() + 3_600_000,
        )
        .unwrap(),
        bypass_governance: false,
    };
    let rejected_legal_hold = PutObjectLegalHoldRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        legal_hold: LegalHoldStatus::Off,
    };
    let rejected_acl = PutObjectAclRequest {
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        acl: PutObjectAclInput::Canned(PutObjectAcl::PublicRead),
        policy_context: PutObjectPolicyContext::default()
            .with_default_canned_acl(PutObjectAcl::PublicRead.policy_condition_value()),
    };
    let rejected_put = PutObjectRequest {
        encryption: WriteEncryptionRequest::none(),
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        object: object_request_with_expected_owner(
            "bucket",
            "foreign-domain-put",
            test_requester(),
            None,
        ),
        data: b"must not publish",
        metadata: &MetadataBlob::new(),
        system_metadata: &SystemMetadata::EMPTY,
        tags: None,
        cond: NO_WRITE,
        acl: NO_PUT_OBJECT_ACL.into(),
    };
    let rejected_copy = CopyObjectRequest {
        source: copy_source("bucket", "key", None),
        destination: object_request_with_expected_owner(
            "bucket",
            "foreign-domain-copy",
            test_requester(),
            None,
        ),
        dst_condition: NO_WRITE,
        directive: MetadataDirective::Copy,
        website_redirect_location: None,
        tagging: TaggingDirective::Copy,
        acl: NO_PUT_OBJECT_ACL.into(),
        policy_context: PutObjectPolicyContext::default(),
        source_sse_customer: None,
        destination_encryption: WriteEncryptionRequest::none(),
        object_lock: ObjectLockState::default(),
    };

    for (operation, result) in [
        (
            "PutObject",
            local
                .put_object_on_admitted_route(&foreign_admission, &rejected_put)
                .map(|_| ()),
        ),
        (
            "CopyObject",
            local
                .copy_object_on_admitted_route(&foreign_admission, &rejected_copy)
                .map(|_| ()),
        ),
        (
            "HeadObject",
            local
                .head_object_on_admitted_route(&foreign_admission, &request)
                .map(|_| ()),
        ),
        (
            "HeadObjectPart",
            local
                .head_object_part_on_admitted_route(&foreign_admission, &part_request)
                .map(|_| ()),
        ),
        (
            "GetObjectAttributes",
            local
                .get_object_attributes_on_admitted_route(&foreign_admission, &attributes_request)
                .map(|_| ()),
        ),
        (
            "GetObjectTagging",
            local
                .get_object_tags_on_admitted_route(&foreign_admission, &metadata_request)
                .map(|_| ()),
        ),
        (
            "GetObjectAcl",
            local
                .get_object_acl_on_admitted_route(&foreign_admission, &metadata_request)
                .map(|_| ()),
        ),
        (
            "GetObjectRetention",
            local
                .get_object_retention_on_admitted_route(&foreign_admission, &metadata_request)
                .map(|_| ()),
        ),
        (
            "GetObjectLegalHold",
            local
                .get_object_legal_hold_on_admitted_route(&foreign_admission, &metadata_request)
                .map(|_| ()),
        ),
        (
            "PutObjectTagging",
            local.put_object_tags_on_admitted_route(&foreign_admission, &rejected_tags),
        ),
        (
            "DeleteObjectTagging",
            local.delete_object_tags_on_admitted_route(&foreign_admission, &metadata_request),
        ),
        (
            "PutObjectRetention",
            local
                .put_object_retention_on_admitted_route(&foreign_admission, &rejected_retention)
                .map(|_| ()),
        ),
        (
            "PutObjectLegalHold",
            local
                .put_object_legal_hold_on_admitted_route(&foreign_admission, &rejected_legal_hold)
                .map(|_| ()),
        ),
        (
            "PutObjectAcl",
            local
                .put_object_acl_on_admitted_route(&foreign_admission, &rejected_acl)
                .map(|_| ()),
        ),
        (
            "DeleteObject",
            local
                .delete_object_on_admitted_route(&foreign_admission, &delete_request)
                .map(|_| ()),
        ),
    ] {
        let error = result.expect_err(operation);
        assert_unclassified_busy_evidence(&error, "store_topology_failure");
    }
    assert_eq!(
        foreign
            .get_object_tags_on_admitted_route(&foreign_admission, &metadata_request)
            .unwrap()
            .as_ref(),
        Some(&canary_tags)
    );
    assert_eq!(
        foreign
            .get_object_retention_on_admitted_route(&foreign_admission, &metadata_request)
            .unwrap(),
        Some(baseline_retention)
    );
    assert_eq!(
        foreign
            .get_object_legal_hold_on_admitted_route(&foreign_admission, &metadata_request)
            .unwrap(),
        Some(LegalHoldStatus::On)
    );
    assert_eq!(
        foreign
            .get_object_acl_on_admitted_route(&foreign_admission, &metadata_request)
            .unwrap()
            .acl_grants,
        baseline_acl.acl_grants
    );
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("foreign-domain-put"),
        )
        .unwrap()
        .is_none());
    assert!(cluster
        .load_existing_live_object(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("foreign-domain-copy"),
        )
        .unwrap()
        .is_none());
    assert_eq!(
        foreign
            .get_object(&GetObjectRequest {
                object: object_version_request_with_expected_owner(
                    "bucket",
                    "copy-domain-canary",
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
                sse_customer: None,
            })
            .unwrap()
            .body
            .read_all()
            .unwrap(),
        b"data"
    );
}

#[test]
fn retained_stream_cleanup_rejects_admission_from_an_unrelated_coordinator() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let local_handle = test_storage_route_handle(Arc::clone(&cluster));
    let foreign_handle = test_storage_route_handle(Arc::clone(&cluster));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));

    local
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let session_id = begin_stream_put_test(&local, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");

    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();
    let Err(error) = local.retained_stream_upload_cleanup(&foreign_admission, &bucket, &key) else {
        panic!("foreign admission unexpectedly minted retained cleanup authority");
    };
    assert_unclassified_busy_evidence(&error, "store_topology_failure");
    cluster
        .load_stream_upload_session(&bucket, &key, &session_id)
        .expect("foreign admission must not abort the durable stream session");

    let local_admission = local.admit_storage_route_for_request().unwrap();
    let cleanup = local
        .retained_stream_upload_cleanup(&local_admission, &bucket, &key)
        .unwrap();
    local
        .abort_stream_upload_with_retained_cleanup(&cleanup, &session_id)
        .unwrap();
    assert!(matches!(
        cluster
            .load_stream_upload_session(&bucket, &key, &session_id)
            .map_err(|error| error.kind()),
        Err(storage::StreamUploadFailureKind::SessionNotFound)
    ));
}

#[test]
fn retained_stream_cleanup_does_not_retry_after_its_deadline() {
    let tmp = test_util::tempdir();
    let cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let admission = coord.admit_storage_route_for_request().unwrap();
    let cleanup = coord
        .retained_stream_upload_cleanup(&admission, &bucket, &key)
        .unwrap();

    let hook = cluster.test_fail_retained_stream_abort_with_contention();
    let error = coord
        .abort_stream_upload_with_retained_cleanup_for_test(
            &cleanup,
            &session_id,
            Duration::from_millis(20),
            Duration::from_millis(100),
        )
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_metadata_command_contention");
    assert_eq!(
        hook.invocation_count(),
        1,
        "the retry delay crosses the deadline, so no second RPC may begin"
    );
    cluster
        .load_stream_upload_session(&bucket, &key, &session_id)
        .expect("exhausted cleanup must leave the durable session for recovery");

    drop(hook);
    coord
        .abort_stream_upload_with_retained_cleanup(&cleanup, &session_id)
        .unwrap();
    assert!(matches!(
        cluster
            .load_stream_upload_session(&bucket, &key, &session_id)
            .map_err(|error| error.kind()),
        Err(storage::StreamUploadFailureKind::SessionNotFound)
    ));
}

#[test]
fn bucket_exists_rejects_stale_admission_from_an_unrelated_coordinator() {
    let initial_tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(initial_tmp.path(), &[0]);
    let (local_runtime_handle, local_handle) =
        test_dynamic_storage_route_handles(Arc::clone(&initial));
    let foreign_handle = test_storage_route_handle(Arc::clone(&initial));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle.clone(),
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));

    local
        .create_bucket_for_owner("default-owner", "old-bucket", false)
        .unwrap();
    let bucket = trusted_bucket_name("old-bucket");
    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();

    let replacement_tmp = test_util::tempdir();
    let replacement =
        make_dynamic_runtime_map_candidate(open_test_storage_cluster(replacement_tmp.path(), &[0]));
    local_runtime_handle
        .install(Arc::clone(&replacement))
        .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &replacement));
    assert!(foreign
        .bucket_exists_on_admitted_route(&foreign_admission, &bucket)
        .unwrap());

    let error = local
        .bucket_exists_on_admitted_route(&foreign_admission, &bucket)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");

    let local_admission = local.admit_storage_route_for_request().unwrap();
    assert!(!local
        .bucket_exists_on_admitted_route(&local_admission, &bucket)
        .unwrap());
}

#[test]
fn bucket_cors_read_rejects_stale_admission_from_an_unrelated_coordinator() {
    let initial_tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(initial_tmp.path(), &[0]);
    let (local_runtime_handle, local_handle) =
        test_dynamic_storage_route_handles(Arc::clone(&initial));
    let foreign_handle = test_storage_route_handle(Arc::clone(&initial));
    let local = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        local_handle.clone(),
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    let foreign = Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
        foreign_handle,
        "us-east-1".to_string(),
        None,
        test_sse_s3_provider(),
        BackgroundWorkerMode::none(),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&local.storage_node(), &foreign.storage_node()));
    assert!(!local.shares_storage_route_admission_with(&foreign));

    local
        .create_bucket_for_owner("default-owner", "cors-bucket", false)
        .unwrap();
    let old_cors = "<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>https://old.example</AllowedOrigin></CORSRule></CORSConfiguration>";
    local
        .put_bucket_cors(&put_bucket_config_request_with_expected_owner(
            "cors-bucket",
            old_cors,
            test_requester(),
            None,
        ))
        .unwrap();
    let bucket = trusted_bucket_name("cors-bucket");
    let foreign_admission = foreign.admit_storage_route_for_request().unwrap();

    let replacement_tmp = test_util::tempdir();
    let replacement =
        make_dynamic_runtime_map_candidate(open_test_storage_cluster(replacement_tmp.path(), &[0]));
    local_runtime_handle
        .install(Arc::clone(&replacement))
        .unwrap();
    local
        .create_bucket_for_owner("default-owner", "cors-bucket", false)
        .unwrap();
    assert_eq!(
        foreign
            .load_bucket_cors_config(&foreign_admission, &bucket)
            .unwrap()
            .as_deref(),
        Some(old_cors)
    );

    let error = local
        .load_bucket_cors_config(&foreign_admission, &bucket)
        .unwrap_err();
    assert_unclassified_busy_evidence(&error, "store_topology_failure");

    let local_admission = local.admit_storage_route_for_request().unwrap();
    assert_eq!(
        local
            .load_bucket_cors_config(&local_admission, &bucket)
            .unwrap(),
        None
    );
}

#[test]
fn maintenance_worker_operations_sample_epoch_refreshed_runtime_map() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    let stale_lifecycle_runtime = coord.read_runtime();

    install_same_store_next_epoch_runtime_map(&runtime_handle);
    let refreshed = handle.current();
    assert!(refreshed.cluster_epoch() > initial.cluster_epoch());

    let lifecycle_runtime =
        super::runtime::lifecycle_runtime_for_sweep(&handle, &stale_lifecycle_runtime);
    assert!(Arc::ptr_eq(lifecycle_runtime.storage_node(), &refreshed));

    let repair = storage::StorageShardRepairSweeper::disabled(handle.clone());
    assert!(repair.test_routes_to(&refreshed));
}

#[test]
fn get_object_pins_runtime_map_for_snapshot_and_body() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "key".to_string())),
        after_object_read_snapshot: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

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

    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("GetObject hook should start route publication")
        .join()
        .unwrap();

    assert_eq!(result.body.read_all().unwrap(), b"pinned-runtime-map");
}

#[test]
fn copy_object_pins_runtime_map_for_source_and_destination() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy-pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let handle_for_hook = handle.clone();
    let runtime_handle_for_hook = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "src".to_string())),
        after_object_read_snapshot: Some(Arc::new(move || {
            let publishing_handle = runtime_handle_for_hook.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            handle_for_hook.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap();

    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("CopyObject hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "dst",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    assert_eq!(result.body.read_all().unwrap(), b"copy-pinned-runtime-map");
}

#[test]
fn object_metadata_pins_runtime_map_after_policy_context_load() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"object-metadata-pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let hook_invocations = Arc::new(AtomicUsize::new(0));
    let hook_invocations_for_hook = Arc::clone(&hook_invocations);
    let publication_threads = Arc::new(Mutex::new(Vec::new()));
    let hook_publication_threads = Arc::clone(&publication_threads);
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_object_metadata_policy_context: Some(Arc::new(move || {
            hook_invocations_for_hook.fetch_add(1, Ordering::SeqCst);
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            hook_publication_threads.lock().unwrap().push(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    put_object_tags_test(
        &coord,
        "bucket",
        "key",
        None,
        "<Tagging><TagSet><Tag><Key>pin</Key><Value>metadata</Value></Tag></TagSet></Tagging>",
        test_requester(),
        None,
    )
    .unwrap();
    publication_threads
        .lock()
        .unwrap()
        .pop()
        .expect("PutObjectTagging hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let tags = get_object_tags_test(&coord, "bucket", "key", None, test_requester(), None)
        .unwrap()
        .unwrap();
    publication_threads
        .lock()
        .unwrap()
        .pop()
        .expect("GetObjectTagging hook should start route publication")
        .join()
        .unwrap();
    assert_eq!(hook_invocations.load(Ordering::SeqCst), 2);
    assert!(tags.contains("<Key>pin</Key>"));
    assert!(tags.contains("<Value>metadata</Value>"));
}

#[test]
fn delete_object_pins_runtime_map_after_authorization() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"delete-pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_loaded: Some(Arc::new(move || {
            hook_runtime_handle.install(Arc::clone(&candidate)).unwrap();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let err = coord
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
        .unwrap_err();
    assert!(matches!(err, ServerError::ObjectNotFound { .. }));
}

#[test]
fn delete_bucket_pins_runtime_map_after_authorization() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let publication_threads = Arc::new(Mutex::new(Vec::new()));
    let hook_publication_threads = Arc::clone(&publication_threads);
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_loaded: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            hook_publication_threads.lock().unwrap().push(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    delete_bucket_test(&coord, "bucket").unwrap();
    publication_threads
        .lock()
        .unwrap()
        .pop()
        .expect("DeleteBucket hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let err = coord
        .head_bucket(&bucket_request_with_expected_owner(
            "bucket",
            test_requester(),
            None,
        ))
        .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn reclaim_worker_follows_runtime_map_refresh_for_bucket_finalize() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let setup_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    setup_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    drop(setup_coord);

    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = setup_coordinator_with_only_reclaim_worker(handle.clone(), Arc::clone(&initial));

    install_same_store_same_epoch_runtime_map(&runtime_handle);
    thread::sleep(Duration::from_millis(250));

    delete_bucket_test(&coord, "bucket").unwrap();

    let bucket = trusted_bucket_name("bucket");
    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        match coord.storage_node().test_bucket_presence(&bucket).unwrap() {
            storage::test_support::TestBucketPresence::Missing => break,
            storage::test_support::TestBucketPresence::Deleting if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            presence => {
                panic!(
                    "reclaim worker did not finalize deleting bucket after runtime-map refresh: {presence:?}"
                );
            }
        }
    }
}

#[test]
fn reclaim_worker_pool_executes_distinct_roots_concurrently() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2, 3]);
    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    initial
        .test_seed_missing_bucket_finalize_work(&trusted_bucket_name("parallel-finalizer-first"))
        .unwrap();
    initial
        .test_seed_missing_bucket_finalize_work(&trusted_bucket_name("parallel-finalizer-second"))
        .unwrap();

    let (arrived_tx, arrived_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let release_rx_for_hook = Arc::clone(&release_rx);
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        reclaim_worker_parallelism_override: Some(2),
        before_reclaim_work_execute: Some(Arc::new(move |_storage_cluster| {
            arrived_tx.send(()).unwrap();
            release_rx_for_hook
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .recv_timeout(TEST_EVENT_TIMEOUT)
                .expect("test must release every concurrently admitted reclaim worker");
        })),
        ..ReclamationTestHooks::default()
    });
    let worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    arrived_rx
        .recv_timeout(TEST_EVENT_TIMEOUT)
        .expect("first reclaim worker must reach execution");
    arrived_rx
        .recv_timeout(TEST_EVENT_TIMEOUT)
        .expect("a second reclaim worker must execute while the first remains blocked");
    release_tx.send(()).unwrap();
    release_tx.send(()).unwrap();

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while initial.test_bucket_delete_finalize_outstanding_depth() != 0 && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(initial.test_bucket_delete_finalize_outstanding_depth(), 0);
    drop(worker);
}

#[test]
fn reclaim_worker_pool_executes_shared_deferred_roots_concurrently() {
    const HOLD_FIRST_WORKER: DeterministicFaultToken =
        DeterministicFaultToken::new("reclaim-shared-deferred-hold-first-worker");
    const HOLD_RETRY_WORKERS: DeterministicFaultToken =
        DeterministicFaultToken::new("reclaim-shared-deferred-hold-retry-workers");
    const WORKER_POOL_EVENT_TIMEOUT: Duration = Duration::from_secs(10);

    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let independent = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    let first_bucket = trusted_bucket_name("shared-deferred-finalize-first");
    let first_bucket_pg = replacement.bucket_pg_id_for(&first_bucket);
    let second_bucket = (0..10_000)
        .map(|index| trusted_bucket_name(format!("shared-deferred-finalize-second-{index}")))
        .find(|bucket| replacement.bucket_pg_id_for(bucket) != first_bucket_pg)
        .expect("test topology must provide a second bucket metadata PG");
    let buckets = [first_bucket, second_bucket];
    for cluster in [&initial, &independent, &replacement] {
        assert_ne!(
            cluster.bucket_pg_id_for(&buckets[0]),
            cluster.bucket_pg_id_for(&buckets[1]),
            "shared deferred roots must avoid unrelated same-PG database contention"
        );
    }
    initial
        .test_seed_missing_bucket_finalize_work(&trusted_bucket_name(
            "shared-deferred-worker-blocker",
        ))
        .unwrap();
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));

    let first_worker_gate = DeterministicFaultGate::new(HOLD_FIRST_WORKER);
    let first_worker_gate_for_hook = Arc::clone(&first_worker_gate);
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_hook = Arc::clone(&calls);
    let runtime_handle_for_hook = runtime_handle.clone();
    let independent_for_hook = Arc::clone(&independent);
    let retry_phase = Arc::new(AtomicBool::new(false));
    let retry_phase_for_hook = Arc::clone(&retry_phase);
    let retry_gates_remaining = Arc::new(AtomicUsize::new(2));
    let retry_gates_remaining_for_hook = Arc::clone(&retry_gates_remaining);
    let (deferred_tx, deferred_rx) = mpsc::channel();
    let (retry_arrived_tx, retry_arrived_rx) = mpsc::channel();
    let retry_worker_gate = DeterministicFaultGate::new(HOLD_RETRY_WORKERS);
    let retry_worker_gate_for_hook = Arc::clone(&retry_worker_gate);
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        reclaim_worker_parallelism_override: Some(2),
        before_reclaim_work_execute: Some(Arc::new(move |_execution_cluster| {
            let call = calls_for_hook.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                first_worker_gate_for_hook.wait_at(HOLD_FIRST_WORKER);
            } else if call == 1 {
                let valid_until = storage::clock::wall_time_millis().saturating_add(250);
                let expiring = process_local_cluster_with_route_map_validity(
                    &independent_for_hook,
                    RouteMapValidity::until_ms(valid_until).unwrap(),
                );
                runtime_handle_for_hook.install(expiring).unwrap();
                while storage::clock::wall_time_millis() <= valid_until {
                    thread::sleep(Duration::from_millis(5));
                }
            } else if retry_phase_for_hook.load(Ordering::SeqCst)
                && retry_gates_remaining_for_hook
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                        remaining.checked_sub(1)
                    })
                    .is_ok()
            {
                retry_arrived_tx.send(()).unwrap();
                retry_worker_gate_for_hook.wait_at(HOLD_RETRY_WORKERS);
            }
        })),
        after_reclaim_work_deferred: Some(Arc::new(move || {
            deferred_tx.send(()).unwrap();
        })),
        ..ReclamationTestHooks::default()
    });
    let worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));
    let _first_worker_release_guard = first_worker_gate.release_on_drop();
    let _retry_worker_release_guard = retry_worker_gate.release_on_drop();
    first_worker_gate.wait_until_arrived(WORKER_POOL_EVENT_TIMEOUT);

    for bucket in &buckets {
        direct_coord
            .create_bucket_for_owner("default-owner", bucket.as_str(), false)
            .unwrap();
        initial.test_begin_current_bucket_delete(bucket).unwrap();
    }
    independent
        .test_seed_current_bucket_finalize_work(&buckets[1])
        .unwrap();
    initial
        .test_seed_current_bucket_finalize_work(&buckets[0])
        .unwrap();
    drop(direct_coord);

    deferred_rx
        .recv_timeout(WORKER_POOL_EVENT_TIMEOUT)
        .expect("one worker must defer the first finalizer root");
    deferred_rx
        .recv_timeout(WORKER_POOL_EVENT_TIMEOUT)
        .expect("the same worker must remain available to defer the second finalizer root");

    retry_phase.store(true, Ordering::SeqCst);
    runtime_handle.install(Arc::clone(&replacement)).unwrap();
    first_worker_gate.release();

    retry_arrived_rx
        .recv_timeout(WORKER_POOL_EVENT_TIMEOUT)
        .expect("one worker must execute a shared deferred root");
    retry_arrived_rx
        .recv_timeout(WORKER_POOL_EVENT_TIMEOUT)
        .expect("another worker must steal the other deferred root concurrently");
    retry_worker_gate.release();

    for bucket in &buckets {
        wait_until_bucket_deleting_or_missing(
            &initial,
            bucket,
            "shared deferred bucket finalizer did not converge after route refresh",
        );
    }
    let deadline = Instant::now() + WORKER_POOL_EVENT_TIMEOUT;
    while (initial.test_bucket_delete_finalize_outstanding_depth() != 0
        || independent.test_bucket_delete_finalize_outstanding_depth() != 0
        || replacement.test_bucket_delete_finalize_outstanding_depth() != 0)
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        initial.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "deferred completion must clear the original queue owner's exact capacity records"
    );
    assert_eq!(
        independent.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "deferred completion must clear the independent queue owner's exact capacity records"
    );
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "execution against the replacement must not leave queue accounting behind"
    );
    drop(worker);
}

#[test]
fn reclaim_worker_resamples_runtime_map_after_dequeue() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("reclaim-work-dequeued-before-route-execution");

    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let bucket = trusted_bucket_name("reclaim-refresh-after-dequeue");
    initial
        .test_seed_missing_bucket_finalize_work(&bucket)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let (observed_cluster_tx, observed_cluster_rx) = mpsc::channel();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        after_reclaim_work_dequeued: Some(Arc::new(move || {
            gate_for_hook.wait_at(TOKEN);
        })),
        before_reclaim_work_execute: Some(Arc::new(move |storage_cluster| {
            let _ = observed_cluster_tx.send(storage_cluster);
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle.clone(), Arc::clone(&initial));
    let _gate_release_guard = gate.release_on_drop();
    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);

    install_same_store_same_epoch_runtime_map_with_changed_primaries(&runtime_handle);
    let expected_cluster = handle.current();
    gate.release();

    let observed_cluster = observed_cluster_rx
        .recv_timeout(TEST_EVENT_TIMEOUT)
        .unwrap();
    assert!(
        Arc::ptr_eq(&observed_cluster, &expected_cluster),
        "reclaim execution must use the runtime map published after work was dequeued"
    );
}

#[test]
fn deferred_bucket_finalize_clears_its_original_runtime_map_queue_owner() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let pg_ids = (0..32).collect::<Vec<_>>();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &pg_ids);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let bucket = trusted_bucket_name("deferred-finalize-runtime-refresh");
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    drop(direct_coord);
    initial.test_begin_current_bucket_delete(&bucket).unwrap();
    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &pg_ids);
    let root = initial
        .test_seed_current_bucket_finalize_work(&bucket)
        .unwrap();

    assert_ne!(
        initial.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "the replacement must own an independent reclaim queue"
    );

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let runtime_handle_for_hook = runtime_handle.clone();
    let replacement_for_hook = Arc::clone(&replacement);
    let duplicate_root = root.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |_execution_cluster| {
            if attempts_for_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                runtime_handle_for_hook
                    .install(Arc::clone(&replacement_for_hook))
                    .unwrap();
                replacement_for_hook.test_duplicate_bucket_finalize_work(&duplicate_root);
            }
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while initial.test_bucket_delete_finalize_outstanding_depth() != 0 && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "the finalizer must retry against the refreshed runtime map"
    );
    assert_eq!(
        initial.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "terminal deferred work must clear the generation that originally owned the queue item"
    );
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "duplicate work must acknowledge the replacement generation's outstanding root"
    );
}

#[test]
fn deferred_bucket_finalize_is_not_starved_by_continuously_queued_hint() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let pg_ids = (0..17).collect::<Vec<_>>();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &pg_ids);
    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let bucket = trusted_bucket_name("deferred-finalize-queued-fairness");
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    drop(direct_coord);
    initial.test_begin_current_bucket_delete(&bucket).unwrap();
    let root = initial
        .test_seed_current_bucket_finalize_work(&bucket)
        .unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let initial_for_hook = Arc::clone(&initial);
    let duplicate_root = root.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |_execution_cluster| {
            let attempt = attempts_for_hook.fetch_add(1, Ordering::SeqCst);
            assert!(attempt < 1_000, "deferred finalizer was starved");
            thread::sleep(Duration::from_millis(1));
            initial_for_hook.test_duplicate_bucket_finalize_work(&duplicate_root);
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        match initial.test_bucket_presence(&bucket).unwrap() {
            storage::test_support::TestBucketPresence::Missing => break,
            storage::test_support::TestBucketPresence::Deleting if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            presence => panic!(
                "deferred finalizer did not make progress through queued hints: {presence:?}"
            ),
        }
    }
    assert!(
        attempts.load(Ordering::SeqCst) >= 3,
        "the test must cross more than one bounded finalizer scan"
    );
}

#[test]
fn deferred_object_reclaim_clears_original_and_duplicate_runtime_map_queue_owners() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "deferred-object-reclaim-refresh", false)
        .unwrap();
    let bucket = trusted_bucket_name("deferred-object-reclaim-refresh");
    let key = trusted_object_key("key");
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket.as_str(),
                key.as_str(),
                test_requester(),
                None,
            ),
            data: b"first payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let reclaim_subject = storage::test_support::capture_object_payload_reclaim_subject(
        &initial,
        &bucket,
        &key,
        VersionId::Null,
    )
    .unwrap();
    let payload_lease =
        storage::test_support::acquire_object_payload_reclaim_lease(&initial, &reclaim_subject)
            .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket.as_str(),
                key.as_str(),
                test_requester(),
                None,
            ),
            data: b"replacement payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    drop(coord);

    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    assert_ne!(
        initial.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "the replacement must own an independent reclaim queue"
    );
    assert_eq!(initial.test_object_payload_reclaim_outstanding_depth(), 1);

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let runtime_handle_for_hook = runtime_handle.clone();
    let replacement_for_hook = Arc::clone(&replacement);
    let duplicate_reclaim_subject = reclaim_subject.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |_execution_cluster| {
            if attempts_for_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                runtime_handle_for_hook
                    .install(Arc::clone(&replacement_for_hook))
                    .unwrap();
                storage::test_support::enqueue_object_payload_reclaim(
                    &replacement_for_hook,
                    &duplicate_reclaim_subject,
                );
            }
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while (initial.test_object_payload_reclaim_outstanding_depth() != 0
        || replacement.test_object_payload_reclaim_outstanding_depth() != 0)
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    drop(payload_lease);
    assert!(
        attempts.load(Ordering::SeqCst) >= 2,
        "the object reclaim must retry against the refreshed runtime map"
    );
    assert_eq!(
        initial.test_object_payload_reclaim_outstanding_depth(),
        0,
        "terminal deferred reclaim must clear its original generation"
    );
    assert_eq!(
        replacement.test_object_payload_reclaim_outstanding_depth(),
        0,
        "duplicate reclaim must acknowledge the replacement generation"
    );
}

#[test]
fn deferred_object_reclaim_is_not_starved_by_continuously_queued_hint() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let bucket = trusted_bucket_name("deferred-object-queued-fairness");
    let key = trusted_object_key("key");
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&initial),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket.as_str(),
                key.as_str(),
                test_requester(),
                None,
            ),
            data: b"first payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let reclaim_subject = storage::test_support::capture_object_payload_reclaim_subject(
        &initial,
        &bucket,
        &key,
        VersionId::Null,
    )
    .unwrap();
    let payload_lease =
        storage::test_support::acquire_object_payload_reclaim_lease(&initial, &reclaim_subject)
            .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket.as_str(),
                key.as_str(),
                test_requester(),
                None,
            ),
            data: b"replacement payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let noise_roots = ["object-fairness-noise-a", "object-fairness-noise-b"].map(|name| {
        let noise_bucket = trusted_bucket_name(name);
        coord
            .create_bucket_for_owner("default-owner", noise_bucket.as_str(), false)
            .unwrap();
        initial
            .test_begin_current_bucket_delete(&noise_bucket)
            .unwrap();
        initial
            .test_seed_current_bucket_finalize_work(&noise_bucket)
            .unwrap()
    });
    drop(coord);

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |execution_cluster| {
            let attempt = attempts_for_hook.fetch_add(1, Ordering::SeqCst);
            assert!(attempt < 1_000, "deferred object reclaim was starved");
            thread::sleep(Duration::from_millis(1));
            execution_cluster
                .test_duplicate_bucket_finalize_work(&noise_roots[attempt % noise_roots.len()]);
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while attempts.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        attempts.load(Ordering::SeqCst) >= 3,
        "the payload lease must defer object reclaim before it is released"
    );
    drop(payload_lease);

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while initial.test_object_payload_reclaim_outstanding_depth() != 0 && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        initial.test_object_payload_reclaim_outstanding_depth(),
        0,
        "deferred object reclaim must make progress through queued hints"
    );
}

#[test]
fn stream_session_sweeper_follows_runtime_map_refresh_for_durable_cleanup() {
    let tmp = test_util::tempdir();
    let time = storage::test_support::test_time_override_guard(1_000);
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);
    initial.test_store_route_map_validity(long_lived_test_route_map_validity());
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&initial),
    );
    let sweeper = StreamSessionSweeper::disabled(handle.clone());
    coord
        .create_bucket_for_owner("default-owner", "stream-cleanup-refresh", false)
        .unwrap();

    let bucket = trusted_bucket_name("stream-cleanup-refresh");
    let key = trusted_object_key("key");
    let session_id = storage::SessionId::try_from("81818181818181818181818181818181").unwrap();
    let cleanup_after = 1_100;
    initial
        .test_create_put_object_stream_session_with_cleanup_deadline(
            &bucket,
            &key,
            &session_id,
            metadata_only_object_encryption(),
            Some(cleanup_after),
        )
        .unwrap();

    install_same_store_same_epoch_runtime_map(&runtime_handle);
    let refreshed = handle.current();
    assert!(!Arc::ptr_eq(&refreshed, &initial));
    let refreshed_session = refreshed
        .load_stream_upload_session(&bucket, &key, &session_id)
        .expect("the refreshed route must observe the durable session before cleanup");
    assert_eq!(
        refreshed_session.cleanup_after,
        Some(cleanup_after),
        "the cleanup deadline must survive route publication"
    );
    assert!(
        storage::test_support::stream_upload_session_exists(
            &refreshed,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap(),
        "the refreshed maintenance scan must discover the durable session"
    );
    time.set(cleanup_after + 1);
    let sweep_summary = sweeper.test_sweep_once();
    assert_eq!(
        sweep_summary.cleaned, 1,
        "storage-owned cleanup must follow the refreshed route handle; summary={sweep_summary:?}"
    );
    assert!(matches!(
        refreshed
            .load_stream_upload_session(&bucket, &key, &session_id)
            .map_err(|error| error.kind()),
        Err(storage::StreamUploadFailureKind::SessionNotFound)
    ));
    assert!(!refreshed
        .test_stream_upload_reservation_exists(&bucket, &key, &session_id)
        .unwrap());
}

#[test]
fn stream_session_sweeper_remains_shared_across_storage_identity_replacement() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);
    initial.test_store_route_map_validity(long_lived_test_route_map_validity());
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let first = storage::StorageStreamSessionSweeper::acquire_shared(&handle).unwrap();

    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    assert_ne!(
        initial.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "the replacement must exercise a distinct process-local storage identity"
    );
    runtime_handle.install(Arc::clone(&replacement)).unwrap();
    assert!(Arc::ptr_eq(&handle.current(), &replacement));

    let reacquired = storage::StorageStreamSessionSweeper::acquire_shared(&handle).unwrap();
    assert!(
        Arc::ptr_eq(&first, &reacquired),
        "one route-publication domain must retain one cleanup worker across storage identities"
    );
}

#[test]
fn shard_scavenger_sweeper_remains_shared_across_storage_identity_replacement() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);
    initial.test_store_route_map_validity(long_lived_test_route_map_validity());
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let first = storage::StorageShardScavengerSweeper::acquire_shared(&handle).unwrap();
    let first_reclaim = storage::StorageReclaimSweeper::acquire_shared(&handle).unwrap();
    let first_repair = storage::StorageShardRepairSweeper::acquire_shared(&handle).unwrap();
    let first_backfill = storage::StorageShardBackfillSweeper::acquire_shared(&handle).unwrap();
    let first_admission = storage::StorageMaintenanceAdmission::acquire_shared(&handle);

    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    assert_ne!(
        initial.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "the replacement must exercise a distinct process-local storage identity"
    );
    runtime_handle.install(Arc::clone(&replacement)).unwrap();
    assert!(Arc::ptr_eq(&handle.current(), &replacement));

    let reacquired = storage::StorageShardScavengerSweeper::acquire_shared(&handle).unwrap();
    let reacquired_reclaim = storage::StorageReclaimSweeper::acquire_shared(&handle).unwrap();
    let reacquired_repair = storage::StorageShardRepairSweeper::acquire_shared(&handle).unwrap();
    let reacquired_backfill =
        storage::StorageShardBackfillSweeper::acquire_shared(&handle).unwrap();
    let reacquired_admission = storage::StorageMaintenanceAdmission::acquire_shared(&handle);
    assert!(
        Arc::ptr_eq(&first, &reacquired),
        "one route-publication domain must retain one shard-scavenger worker across storage identities"
    );
    assert!(
        Arc::ptr_eq(&first_reclaim, &reacquired_reclaim),
        "one route-publication domain must retain one reclaim worker across storage identities"
    );
    assert!(
        Arc::ptr_eq(&first_admission, &reacquired_admission),
        "all maintenance workers in one route-publication domain must retain one admission domain"
    );
    assert!(
        Arc::ptr_eq(&first_repair, &reacquired_repair),
        "one route-publication domain must retain one shard-repair worker across storage identities"
    );
    assert!(
        Arc::ptr_eq(&first_backfill, &reacquired_backfill),
        "one route-publication domain must retain one shard-backfill worker across storage identities"
    );
}

#[test]
fn maintenance_registries_separate_independent_route_domains_over_same_cluster() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0]);
    initial.test_store_route_map_validity(long_lived_test_route_map_validity());
    let first_runtime = StorageClusterRuntimeMapHandle::new(Arc::clone(&initial)).unwrap();
    let first_handle = first_runtime.route_handle();
    let second_runtime = StorageClusterRuntimeMapHandle::new(Arc::clone(&initial)).unwrap();
    let second_handle = second_runtime.route_handle();
    assert!(Arc::ptr_eq(
        &first_handle.current(),
        &second_handle.current()
    ));
    assert!(
        !first_handle.shares_route_admission_with(&second_handle),
        "independently constructed runtime handles must have distinct publication domains"
    );

    let first_admission = storage::StorageMaintenanceAdmission::acquire_shared(&first_handle);
    let second_admission = storage::StorageMaintenanceAdmission::acquire_shared(&second_handle);
    let first_reclaim = storage::StorageReclaimSweeper::acquire_shared(&first_handle).unwrap();
    let second_reclaim = storage::StorageReclaimSweeper::acquire_shared(&second_handle).unwrap();
    let first_shard = storage::StorageShardScavengerSweeper::acquire_shared(&first_handle).unwrap();
    let second_shard =
        storage::StorageShardScavengerSweeper::acquire_shared(&second_handle).unwrap();
    let first_stream = storage::StorageStreamSessionSweeper::acquire_shared(&first_handle).unwrap();
    let second_stream =
        storage::StorageStreamSessionSweeper::acquire_shared(&second_handle).unwrap();
    let first_repair = storage::StorageShardRepairSweeper::acquire_shared(&first_handle).unwrap();
    let second_repair = storage::StorageShardRepairSweeper::acquire_shared(&second_handle).unwrap();
    let first_backfill =
        storage::StorageShardBackfillSweeper::acquire_shared(&first_handle).unwrap();
    let second_backfill =
        storage::StorageShardBackfillSweeper::acquire_shared(&second_handle).unwrap();

    assert!(!Arc::ptr_eq(&first_admission, &second_admission));
    assert!(!Arc::ptr_eq(&first_reclaim, &second_reclaim));
    assert!(!Arc::ptr_eq(&first_shard, &second_shard));
    assert!(!Arc::ptr_eq(&first_stream, &second_stream));
    assert!(!Arc::ptr_eq(&first_repair, &second_repair));
    assert!(!Arc::ptr_eq(&first_backfill, &second_backfill));

    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    second_runtime.install(Arc::clone(&replacement)).unwrap();
    assert!(Arc::ptr_eq(&first_handle.current(), &initial));
    assert!(Arc::ptr_eq(&second_handle.current(), &replacement));
    assert!(first_reclaim.test_routes_to(&initial));
    assert!(second_reclaim.test_routes_to(&replacement));
    assert!(first_shard.test_routes_to(&initial));
    assert!(second_shard.test_routes_to(&replacement));
    assert!(first_stream.test_routes_to(&initial));
    assert!(second_stream.test_routes_to(&replacement));
    assert!(first_repair.test_routes_to(&initial));
    assert!(second_repair.test_routes_to(&replacement));
    assert!(first_backfill.test_routes_to(&initial));
    assert!(second_backfill.test_routes_to(&replacement));

    assert!(Arc::ptr_eq(
        &first_admission,
        &storage::StorageMaintenanceAdmission::acquire_shared(&first_handle)
    ));
    assert!(Arc::ptr_eq(
        &second_admission,
        &storage::StorageMaintenanceAdmission::acquire_shared(&second_handle)
    ));
    assert!(Arc::ptr_eq(
        &first_reclaim,
        &storage::StorageReclaimSweeper::acquire_shared(&first_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_reclaim,
        &storage::StorageReclaimSweeper::acquire_shared(&second_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &first_shard,
        &storage::StorageShardScavengerSweeper::acquire_shared(&first_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_shard,
        &storage::StorageShardScavengerSweeper::acquire_shared(&second_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &first_stream,
        &storage::StorageStreamSessionSweeper::acquire_shared(&first_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_stream,
        &storage::StorageStreamSessionSweeper::acquire_shared(&second_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &first_repair,
        &storage::StorageShardRepairSweeper::acquire_shared(&first_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_repair,
        &storage::StorageShardRepairSweeper::acquire_shared(&second_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &first_backfill,
        &storage::StorageShardBackfillSweeper::acquire_shared(&first_handle).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_backfill,
        &storage::StorageShardBackfillSweeper::acquire_shared(&second_handle).unwrap()
    ));
}

#[test]
fn reclaim_worker_retries_bucket_delete_begin_after_early_route_map_failure() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-retry-after-route-refresh");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();

    let expired = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&expired));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle.clone(), Arc::clone(&expired));

    expired.test_enqueue_bucket_delete_begin_subject(&bucket_subject);
    thread::sleep(Duration::from_millis(350));

    assert_eq!(
        initial.test_bucket_presence(&bucket).unwrap(),
        storage::test_support::TestBucketPresence::Active,
        "expired route map should make the first background begin retryable before it can mark deleting"
    );

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        match initial.test_bucket_presence(&bucket).unwrap() {
            storage::test_support::TestBucketPresence::Deleting
            | storage::test_support::TestBucketPresence::Missing => break,
            storage::test_support::TestBucketPresence::Active if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            storage::test_support::TestBucketPresence::Active => {
                panic!("reclaim worker did not retry BucketDeleteBegin after route refresh");
            }
        }
    }
}

#[test]
fn deferred_bucket_delete_begin_clears_independent_original_queue_owner() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("deferred-begin-independent-queue-owner");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("old-owner", bucket.as_str(), false)
        .unwrap();
    let stale_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();

    let expired = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    assert_ne!(
        initial.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "the replacement must own an independent reclaim queue"
    );
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&expired));
    let (deferred_tx, deferred_rx) = mpsc::channel();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(initial.process_local_registry_key()),
        after_reclaim_work_deferred: Some(Arc::new(move || {
            let _ = deferred_tx.send(());
        })),
        ..ReclamationTestHooks::default()
    });
    let worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&expired));
    expired.test_enqueue_bucket_delete_begin_subject(&stale_subject);
    deferred_rx
        .recv_timeout(TEST_EVENT_TIMEOUT)
        .expect("the expired route must defer the original BucketDeleteBegin");
    assert_eq!(
        initial.test_bucket_delete_finalize_outstanding_depth(),
        1,
        "the original runtime state must retain the deferred begin admission"
    );
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "the replacement must not own the deferred begin admission"
    );

    initial.test_begin_current_bucket_delete(&bucket).unwrap();
    finalize_deleting_bucket_metadata_for_test(&initial, &bucket);
    direct_coord
        .create_bucket_for_owner("new-owner", bucket.as_str(), false)
        .unwrap();
    assert!(initial
        .test_current_bucket_is_distinct_active_incarnation(&stale_subject)
        .unwrap());
    runtime_handle.install(Arc::clone(&replacement)).unwrap();

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while initial.test_bucket_delete_finalize_outstanding_depth() != 0 && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        initial.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "stale deferred begin cleanup must release its original queue owner's capacity"
    );
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "stale deferred begin cleanup must not create replacement-owner accounting"
    );
    assert!(initial
        .test_current_bucket_is_distinct_active_incarnation(&stale_subject)
        .unwrap());
    drop(worker);
}

#[test]
fn deferred_bucket_delete_begin_is_not_starved_by_continuously_queued_hint() {
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("deferred-delete-begin-queued-fairness");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();

    let expired = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&expired));
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let duplicate_subject = bucket_subject.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(expired.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |execution_cluster| {
            let attempt = attempts_for_hook.fetch_add(1, Ordering::SeqCst);
            assert!(attempt < 1_000, "deferred bucket-delete begin was starved");
            thread::sleep(Duration::from_millis(1));
            execution_cluster.test_enqueue_bucket_delete_begin_subject(&duplicate_subject);
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&expired));
    expired.test_enqueue_bucket_delete_begin_subject(&bucket_subject);

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while attempts.load(Ordering::SeqCst) < 3 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        attempts.load(Ordering::SeqCst) >= 3,
        "the expired route must defer bucket-delete begin before route refresh"
    );
    assert_eq!(
        initial.test_bucket_presence(&bucket).unwrap(),
        storage::test_support::TestBucketPresence::Active,
        "the expired route must not begin bucket deletion"
    );

    install_same_store_next_epoch_runtime_map(&runtime_handle);
    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "deferred BucketDeleteBegin did not make progress through queued hints",
    );
}

#[test]
fn bucket_delete_begin_marks_deleting_on_retained_route_after_runtime_map_primary_move() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-retained-route");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let direct_coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&initial));
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();
    let installed_next_epoch = Arc::new(AtomicBool::new(false));
    let installed_next_epoch_for_hook = Arc::clone(&installed_next_epoch);
    let runtime_handle_for_hook = runtime_handle.clone();
    let _hook_guard = initial.test_install_after_bucket_delete_final_visibility_proven_hook(
        Arc::new(move || {
            install_same_store_next_epoch_runtime_map_with_changed_primaries(
                &runtime_handle_for_hook,
            );
            installed_next_epoch_for_hook.store(true, Ordering::SeqCst);
            Ok(())
        }),
    );

    initial
        .test_begin_current_bucket_delete(&bucket)
        .expect("pinned DeleteBucket begin should commit on retained route after runtime-map move");
    assert!(
        installed_next_epoch.load(Ordering::SeqCst),
        "test hook should install the next-epoch route map before mark-deleting apply"
    );

    let current = handle.current();
    assert_eq!(
        current.cluster_epoch().get(),
        initial.cluster_epoch().get() + 1,
        "runtime map should advance while the pinned operation is still running"
    );
    assert!(
        current.test_all_pg_primaries_differ_from(&initial),
        "current route should move the bucket PG primary away from the pinned route"
    );
    assert!(current
        .test_current_bucket_delete_marked_once(&bucket_subject)
        .expect("current route should observe the retained-route commit"));
}

fn wait_until_bucket_deleting_or_missing(
    cluster: &StorageCluster,
    bucket: &BucketName,
    context: &str,
) {
    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        match cluster.test_bucket_presence(bucket).unwrap() {
            storage::test_support::TestBucketPresence::Deleting
            | storage::test_support::TestBucketPresence::Missing => return,
            storage::test_support::TestBucketPresence::Active if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            storage::test_support::TestBucketPresence::Active => panic!("{context}"),
        }
    }
}

#[test]
fn reclaim_worker_adopts_bucket_delete_begin_after_partial_frontier() {
    const PG_COUNT: u32 = 32;

    let tmp = test_util::tempdir();
    let pg_ids: Vec<u32> = (0..PG_COUNT).collect();
    let bucket = trusted_bucket_name("bucket-delete-begin-worker-frontier");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &pg_ids);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();

    let fail_after_first_frontier = Arc::new(AtomicBool::new(true));
    let fail_after_first_frontier_for_hook = Arc::clone(&fail_after_first_frontier);
    let _progress_hook_guard = initial
        .test_install_after_bucket_delete_post_reservation_progress_hook(Arc::new(
            move |progress| {
                if progress
                    == storage::test_support::TestBucketDeletePostReservationProgress::MoreFrontiersRemain
                    && fail_after_first_frontier_for_hook.swap(false, Ordering::SeqCst)
                {
                    return Err(storage::test_support::injected_retryable_convergence_failure());
                }
                Ok(())
            },
        ));

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    let err = initial
        .test_begin_current_bucket_delete(&bucket)
        .unwrap_err();
    assert!(
        matches!(err.kind(), storage::BucketWriteDrainFailureKind::SlowDown),
        "foreground DeleteBucket should preserve the attempt on injected route expiry, got {err:?}"
    );
    assert!(
        !fail_after_first_frontier.load(Ordering::SeqCst),
        "test hook should fail after the first persisted post-reservation frontier"
    );

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        match initial.test_bucket_presence(&bucket).unwrap() {
            storage::test_support::TestBucketPresence::Deleting
            | storage::test_support::TestBucketPresence::Missing => break,
            storage::test_support::TestBucketPresence::Active if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            storage::test_support::TestBucketPresence::Active => {
                panic!("reclaim worker did not adopt partial BucketDeleteBegin");
            }
        }
    }
}

#[test]
fn reclaim_worker_adopts_bucket_delete_begin_from_stream_cleanup_phase() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-worker-stream-cleanup");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_seed_bucket_delete_attempt(
            &bucket,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::StreamCleanup,
            "seeded stream-cleanup retryable attempt".to_string(),
        )
        .unwrap();

    let post_reservation_scan_ran = Arc::new(AtomicBool::new(false));
    let post_reservation_scan_ran_for_hook = Arc::clone(&post_reservation_scan_ran);
    let initial_scan_ran = Arc::new(AtomicBool::new(false));
    let initial_scan_ran_for_hook = Arc::clone(&initial_scan_ran);
    let _exact_drain_hook_guard =
        initial.test_install_before_bucket_delete_exact_drain_hook(Arc::new(move |start| {
            if start == storage::test_support::TestBucketDeleteExactDrainStart::Fresh {
                initial_scan_ran_for_hook.store(true, Ordering::SeqCst);
                return Err(storage::test_support::injected_internal_storage_failure());
            }
            Ok(())
        }));
    let _progress_hook_guard = initial
        .test_install_after_bucket_delete_post_reservation_progress_hook(Arc::new(
            move |_progress| {
                post_reservation_scan_ran_for_hook.store(true, Ordering::SeqCst);
                Ok(())
            },
        ));

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));
    initial.test_enqueue_bucket_delete_begin_subject(&bucket_subject);

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "reclaim worker did not adopt stream-cleanup BucketDeleteBegin",
    );

    assert!(
        post_reservation_scan_ran.load(Ordering::SeqCst),
        "stream-cleanup worker adoption must still revalidate the post-reservation object-PG drain"
    );
    assert!(
        !initial_scan_ran.load(Ordering::SeqCst),
        "stream-cleanup worker adoption must skip the initial pre-cleanup exact-bucket drain"
    );
}

#[test]
fn reclaim_worker_adopts_bucket_delete_begin_from_reservation_wait_phase() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-worker-reservation-wait");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_seed_bucket_delete_attempt(
            &bucket,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::ReservationWait,
            "seeded reservation-wait retryable attempt".to_string(),
        )
        .unwrap();

    let post_reservation_scan_ran = Arc::new(AtomicBool::new(false));
    let post_reservation_scan_ran_for_hook = Arc::clone(&post_reservation_scan_ran);
    let initial_scan_ran = Arc::new(AtomicBool::new(false));
    let initial_scan_ran_for_hook = Arc::clone(&initial_scan_ran);
    let _exact_drain_hook_guard =
        initial.test_install_before_bucket_delete_exact_drain_hook(Arc::new(move |start| {
            if start == storage::test_support::TestBucketDeleteExactDrainStart::Fresh {
                initial_scan_ran_for_hook.store(true, Ordering::SeqCst);
                return Err(storage::test_support::injected_internal_storage_failure());
            }
            Ok(())
        }));
    let _progress_hook_guard = initial
        .test_install_after_bucket_delete_post_reservation_progress_hook(Arc::new(
            move |_progress| {
                post_reservation_scan_ran_for_hook.store(true, Ordering::SeqCst);
                Ok(())
            },
        ));

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));
    initial.test_enqueue_bucket_delete_begin_subject(&bucket_subject);

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "reclaim worker did not adopt reservation-wait BucketDeleteBegin",
    );

    assert!(
        post_reservation_scan_ran.load(Ordering::SeqCst),
        "reservation-wait worker adoption must still revalidate the post-reservation object-PG drain"
    );
    assert!(
        !initial_scan_ran.load(Ordering::SeqCst),
        "reservation-wait worker adoption must skip the initial pre-cleanup exact-bucket drain"
    );
}

#[test]
fn reclaim_worker_adopts_bucket_delete_begin_from_final_visibility_phase() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-worker-final-visibility");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_seed_bucket_delete_attempt(
            &bucket,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::FinalVisibilityCheck,
            "seeded final-visibility retryable attempt".to_string(),
        )
        .unwrap();

    let exact_drain_ran = Arc::new(AtomicBool::new(false));
    let exact_drain_ran_for_hook = Arc::clone(&exact_drain_ran);
    let _exact_drain_hook_guard =
        initial.test_install_before_bucket_delete_exact_drain_hook(Arc::new(move |start| {
            exact_drain_ran_for_hook.store(true, Ordering::SeqCst);
            let _ = start;
            Err(storage::test_support::injected_internal_storage_failure())
        }));

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));
    initial.test_enqueue_bucket_delete_begin_subject(&bucket_subject);

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "reclaim worker did not adopt final-visibility BucketDeleteBegin",
    );

    assert!(
        !exact_drain_ran.load(Ordering::SeqCst),
        "final-visibility worker adoption must skip exact-bucket drain phases"
    );
}

#[test]
fn reclaim_worker_adopts_bucket_delete_begin_from_final_visibility_proven_phase() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-worker-final-visibility-proven");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let bucket_subject = initial
        .test_seed_bucket_delete_attempt(
            &bucket,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::FinalVisibilityProven,
            "seeded final-visibility-proven retryable attempt".to_string(),
        )
        .unwrap();

    let visibility_check_ran = Arc::new(AtomicBool::new(false));
    let visibility_check_ran_for_hook = Arc::clone(&visibility_check_ran);
    let _visibility_hook_guard =
        initial.test_install_before_bucket_delete_final_visibility_hook(Arc::new(move || {
            visibility_check_ran_for_hook.store(true, Ordering::SeqCst);
            Err(storage::test_support::injected_internal_storage_failure())
        }));

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));
    initial.test_enqueue_bucket_delete_begin_subject(&bucket_subject);

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "reclaim worker did not adopt final-visibility-proven BucketDeleteBegin",
    );

    assert!(
        !visibility_check_ran.load(Ordering::SeqCst),
        "final-visibility-proven worker adoption must skip the visibility scan"
    );
}

#[test]
fn reclaim_worker_drops_stale_bucket_delete_begin_after_bucket_recreate() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-stale-recreate");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("old-owner", bucket.as_str(), false)
        .unwrap();
    let old_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();

    let expired = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&expired));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle.clone(), Arc::clone(&expired));

    expired.test_enqueue_bucket_delete_begin_subject(&old_subject);
    thread::sleep(Duration::from_millis(350));

    initial.test_begin_current_bucket_delete(&bucket).unwrap();
    finalize_deleting_bucket_metadata_for_test(&initial, &bucket);
    direct_coord
        .create_bucket_for_owner("new-owner", bucket.as_str(), false)
        .unwrap();
    assert!(initial
        .test_current_bucket_is_distinct_active_incarnation(&old_subject)
        .unwrap());
    direct_coord
        .head_bucket(&bucket_request_with_expected_owner(
            bucket.as_str(),
            test_helpers::requester("new-owner"),
            None,
        ))
        .unwrap();

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    loop {
        assert!(
            initial
                .test_current_bucket_is_distinct_active_incarnation(&old_subject)
                .unwrap(),
            "stale BucketDeleteBegin must not delete the recreated bucket"
        );
        if expired.test_bucket_delete_finalize_outstanding_depth() == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "stale BucketDeleteBegin must release its finalizer admission capacity"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        expired.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "stale BucketDeleteBegin must not retain finalizer admission capacity"
    );
}

#[test]
fn reclaim_worker_drops_only_stale_begin_when_newer_same_incarnation_begin_is_queued() {
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-stale-same-incarnation");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let stale_subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();
    direct_coord
        .put_bucket_versioning(&PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner(bucket.as_str(), test_requester(), None),
            state: BucketVersioningState::Enabled,
        })
        .unwrap();
    let current_subject = initial
        .test_seed_bucket_delete_attempt(
            &bucket,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::StreamCleanup,
            "same-incarnation replacement begin".to_string(),
        )
        .unwrap();

    initial.test_enqueue_bucket_delete_begin_subject(&stale_subject);
    initial.test_enqueue_bucket_delete_begin_subject(&current_subject);
    assert_eq!(
        initial.test_bucket_delete_finalize_outstanding_depth(),
        1,
        "same-incarnation C1 and C2 must share one capacity slot"
    );

    let (_runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let _coord = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&initial));

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "stale C1 cleanup erased the queued same-incarnation C2 delete",
    );
}

#[test]
fn duplicate_bucket_delete_begin_clears_replacement_queue_owner_capacity() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("duplicate-bucket-delete-begin-runtime-owner");

    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let bucket = trusted_bucket_name("bucket-delete-begin-duplicate-runtime-owner");
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let direct_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            Arc::clone(&initial),
        );
    direct_coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    let subject = initial
        .test_capture_bucket_delete_begin_subject(&bucket)
        .unwrap();

    let expired = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let replacement = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    assert_ne!(
        expired.process_local_registry_key(),
        replacement.process_local_registry_key(),
        "runtime-map generations must own independent reclaim queues"
    );
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&expired));
    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_hook = Arc::clone(&attempts);
    let runtime_handle_for_hook = runtime_handle.clone();
    let replacement_for_hook = Arc::clone(&replacement);
    let duplicate_subject = subject.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(expired.process_local_registry_key()),
        before_reclaim_work_execute: Some(Arc::new(move |_execution_cluster| {
            if attempts_for_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                runtime_handle_for_hook
                    .install(Arc::clone(&replacement_for_hook))
                    .unwrap();
                replacement_for_hook.test_enqueue_bucket_delete_begin_subject(&duplicate_subject);
                gate_for_hook.wait_at(TOKEN);
            }
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker = setup_coordinator_with_only_reclaim_worker(handle, Arc::clone(&expired));
    let _gate_release_guard = gate.release_on_drop();
    expired.test_enqueue_bucket_delete_begin_subject(&subject);
    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        1,
        "the duplicate queue owner must account for its durable begin hint"
    );
    gate.release();

    let deadline = Instant::now() + TEST_EVENT_TIMEOUT;
    while replacement.test_bucket_delete_finalize_outstanding_depth() != 0
        && Instant::now() < deadline
    {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        replacement.test_bucket_delete_finalize_outstanding_depth(),
        0,
        "duplicate suppression must clear the duplicate queue owner's capacity"
    );

    wait_until_bucket_deleting_or_missing(
        &initial,
        &bucket,
        "original BucketDeleteBegin did not recover after duplicate acknowledgement",
    );
}

#[test]
fn bucket_subresource_write_pins_runtime_map_after_authorization() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_loaded: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    let lifecycle = "<LifecycleConfiguration><Rule><ID>pin</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
    put_bucket_lifecycle_test(&coord, "bucket", lifecycle, test_requester(), None).unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("bucket lifecycle hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let stored = coord
        .get_bucket_lifecycle(&bucket_request_with_expected_owner(
            "bucket",
            test_requester(),
            None,
        ))
        .unwrap()
        .unwrap();
    assert!(stored.contains("<ID>pin</ID>"));
}

#[test]
fn bucket_subresource_write_pins_runtime_map_before_authorization() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some("bucket".to_string()),
        after_bucket_mutation_storage_node_capture: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    let lifecycle = "<LifecycleConfiguration><Rule><ID>pin-before-auth</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>";
    put_bucket_lifecycle_test(&coord, "bucket", lifecycle, test_requester(), None).unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("bucket lifecycle hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let stored = coord
        .get_bucket_lifecycle(&bucket_request_with_expected_owner(
            "bucket",
            test_requester(),
            None,
        ))
        .unwrap()
        .unwrap();
    assert!(stored.contains("<ID>pin-before-auth</ID>"));
}

#[test]
fn upload_part_copy_pins_runtime_map_after_stream_session_create() {
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"upload-part-copy-pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "dst", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "dst".to_string())),
        after_upload_part_copy_stream_session: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    coord
        .upload_part_copy(&UploadPartCopyRequest {
            source: copy_source("bucket", "src", None),
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: None,
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("UploadPartCopy hook should start route publication")
        .join()
        .unwrap();
}

#[test]
fn put_object_pins_runtime_map_after_bucket_write_reservation() {
    let bucket = "direct-put-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some(bucket.to_string()),
        after_loaded: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "key", test_requester(), None),
            data: b"direct-put-pinned-runtime-map",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("PutObject hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        result.body.read_all().unwrap(),
        b"direct-put-pinned-runtime-map"
    );
}

fn install_next_epoch_runtime_map_with_historical_routes(handle: &StorageClusterRuntimeMapHandle) {
    handle
        .test_install_next_epoch_with_retained_routes()
        .unwrap();
}

fn begin_next_epoch_runtime_map_publication_with_historical_routes(
    runtime_handle: &StorageClusterRuntimeMapHandle,
) -> thread::JoinHandle<()> {
    let publishing_handle = runtime_handle.clone();
    let publication_thread = thread::spawn(move || {
        install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
    });
    runtime_handle
        .route_handle()
        .test_wait_until_route_publication_is_pending();
    publication_thread
}

fn install_same_store_next_epoch_runtime_map(handle: &StorageClusterRuntimeMapHandle) {
    handle
        .test_install_next_epoch_with_retained_routes()
        .unwrap();
}

fn install_same_store_same_epoch_runtime_map(handle: &StorageClusterRuntimeMapHandle) {
    handle.test_install_same_epoch_topology_refresh().unwrap();
}

fn install_same_store_same_epoch_runtime_map_with_changed_primaries(
    handle: &StorageClusterRuntimeMapHandle,
) {
    handle
        .test_install_same_epoch_with_changed_primaries()
        .unwrap();
}

fn install_same_store_next_epoch_runtime_map_with_changed_primaries(
    handle: &StorageClusterRuntimeMapHandle,
) {
    handle
        .test_install_next_epoch_with_changed_primaries()
        .unwrap();
}

fn process_local_cluster_with_route_map_validity(
    initial: &Arc<StorageCluster>,
    route_map_validity: RouteMapValidity,
) -> Arc<StorageCluster> {
    initial
        .test_clone_with_dynamic_route_map_validity(route_map_validity)
        .unwrap()
}

fn same_epoch_cluster_with_stale_current_pg_routes(
    initial: &Arc<StorageCluster>,
) -> Arc<StorageCluster> {
    initial.test_clone_with_stale_current_pg_routes().unwrap()
}

#[test]
fn put_object_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("put-object-before-metadata-apply");

    let bucket = "direct-put-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitDirectPutObject {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let put_coord = Arc::clone(&coord);
    let put_thread = thread::spawn(move || {
        let metadata = MetadataBlob::new();
        test_helpers::put_object(
            &put_coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: b"direct-put-crosses-epoch-change",
                metadata: &metadata,
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.advanced_exactly_by(&before_object_pg_proof, 1),
        "direct PUT should have applied only the generation-reservation command before the pre-commit gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    let put_result = put_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    assert_eq!(put_result.version_id, VersionId::Null);
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "direct PUT crossing an epoch change should append exactly one commit command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "direct PUT command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "direct PUT command should change the object-PG materialized state digest"
    );

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        result.body.read_all().unwrap(),
        b"direct-put-crosses-epoch-change"
    );
}

#[test]
fn overwrite_object_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("overwrite-object-before-metadata-apply");

    let bucket = "overwrite-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"old-body",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitDirectPutObject {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let put_coord = Arc::clone(&coord);
    let put_thread = thread::spawn(move || {
        let metadata = MetadataBlob::new();
        test_helpers::put_object(
            &put_coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: b"new-body",
                metadata: &metadata,
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.advanced_exactly_by(&before_object_pg_proof, 1),
        "overwrite should have applied only the generation-reservation command before the pre-commit gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    let put_result = put_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    assert_eq!(put_result.version_id, VersionId::Null);
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "overwrite crossing an epoch change should append exactly one commit command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "overwrite command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "overwrite command should change the object-PG materialized state digest"
    );

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"new-body");
}

#[test]
fn copy_object_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("copy-object-before-metadata-apply");

    let bucket = "copy-object-epoch-change-bucket";
    let src_key = "src";
    let dst_key = "dst";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, src_key, test_requester(), None),
            data: b"copy-crosses-epoch-change",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let dst_object_key = trusted_object_key(dst_key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let pre_commit_kinds = Arc::new(Mutex::new(Vec::new()));
    let gate_for_hook = Arc::clone(&gate);
    let pre_commit_kinds_for_hook = Arc::clone(&pre_commit_kinds);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &dst_object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitDirectPutObject {
                gate_for_hook.wait_at(TOKEN);
            } else {
                let mut kinds = pre_commit_kinds_for_hook.lock().unwrap();
                if kinds.last() != Some(&kind) {
                    kinds.push(kind);
                }
            }
            Ok(())
        }),
    );

    let copy_coord = Arc::clone(&coord);
    let copy_thread = thread::spawn(move || {
        copy_coord.copy_object(&CopyObjectRequest {
            source: copy_source(bucket, src_key, None),
            destination: object_request_with_expected_owner(
                bucket,
                dst_key,
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.advanced_exactly_by(&before_object_pg_proof, 2),
        "copy should have atomically created the stream and its generation, then appended before the destination commit gate"
    );
    assert_eq!(
        pre_commit_kinds.lock().unwrap().as_slice(),
        &[
            MetadataCommandApplyTestKind::CreateStreamUpload,
            MetadataCommandApplyTestKind::AppendStreamSegment,
        ],
        "copy should apply the expected destination command prefix before the gated commit"
    );

    let publishing_handle = runtime_handle.clone();
    let publication_thread = thread::spawn(move || {
        install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
    });
    handle.test_wait_until_route_publication_is_pending();

    gate.release();
    let copy_result = copy_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    assert_eq!(copy_result.version_id, VersionId::Null);
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "copy crossing an epoch change should append exactly one destination commit command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "copy destination commit should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "copy destination commit should change the object-PG materialized state digest"
    );

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                dst_key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        result.body.read_all().unwrap(),
        b"copy-crosses-epoch-change"
    );
}

#[test]
fn delete_object_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("delete-object-before-metadata-apply");

    let bucket = "delete-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"delete-me",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::DeleteObjectVersion {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let delete_coord = Arc::clone(&coord);
    let delete_thread = thread::spawn(move || {
        delete_coord.delete_object(&delete_object_request(
            bucket,
            key,
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "delete should not apply the object-PG command before the pre-apply gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    delete_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&before_object_pg_proof, 1),
        "delete crossing an epoch change should append exactly one delete command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "delete command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "delete command should change the object-PG materialized state digest"
    );

    let err = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::ObjectNotFound { .. }));
}

#[test]
fn complete_multipart_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("complete-multipart-before-metadata-apply");

    let bucket = "complete-multipart-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let (upload_id, parts) =
        create_upload_with_parts(&coord, bucket, key, &[(1, b"multipart-crosses-epoch")]);

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitMultipartObject {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let complete_coord = Arc::clone(&coord);
    let complete_thread = thread::spawn(move || {
        complete_coord.complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                key,
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "multipart completion should not apply an object-PG command before the pre-commit gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    let complete_result = complete_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    assert_eq!(complete_result.version_id, VersionId::Null);
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "multipart completion crossing an epoch change should append exactly one commit command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "multipart completion command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "multipart completion command should change the object-PG materialized state digest"
    );

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"multipart-crosses-epoch");
}

#[test]
fn upload_part_finalize_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("upload-part-finalize-before-metadata-apply");

    let bucket = "upload-part-finalize-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();
    let session = begin_stream_part_test(&coord, bucket, key, &upload.upload_id, 1).unwrap();
    let data = b"upload-part-finalize-crosses-epoch-change";
    coord
        .append_plaintext_stream_segment_for_test(bucket, key, &session.session_id, 0, data)
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitStreamPart {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let finalize_coord = Arc::clone(&coord);
    let upload_id = upload.upload_id.clone();
    let session_id = session.session_id.clone();
    let finalize_thread = thread::spawn(move || {
        finalize_coord.finalize_stream_part(FinalizeStreamPartRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                key,
                &upload_id,
                test_requester(),
                None,
            ),
            session_id: &session_id,
            part_number: 1,
            crc64: checksum::crc64::checksum(data),
            total_size: data.len() as u64,
            claimed_checksum: None,
            computed_checksum: None,
        })
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "UploadPart finalization should not apply an object-PG command before the pre-commit gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    let part = finalize_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "UploadPart finalization crossing an epoch change should append exactly one part commit after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "UploadPart finalization command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "UploadPart finalization command should change the object-PG materialized state digest"
    );

    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                key,
                &upload.upload_id,
                test_requester(),
                None,
            ),
            parts: &[CompletePart {
                part_number: 1,
                etag: part.etag,
                checksum: None,
            }],
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), data);
}

#[test]
fn upload_part_copy_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("upload-part-copy-before-metadata-apply");

    let bucket = "upload-part-copy-epoch-change-bucket";
    let src_key = "src";
    let dst_key = "dst";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let source_payload = b"upload-part-copy-crosses-epoch-change";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, src_key, test_requester(), None),
            data: source_payload,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, dst_key, test_requester(), None),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let dst_object_key = trusted_object_key(dst_key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let pre_commit_kinds = Arc::new(Mutex::new(Vec::new()));
    let gate_for_hook = Arc::clone(&gate);
    let pre_commit_kinds_for_hook = Arc::clone(&pre_commit_kinds);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &dst_object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::CommitStreamPart {
                gate_for_hook.wait_at(TOKEN);
            } else {
                let mut kinds = pre_commit_kinds_for_hook.lock().unwrap();
                if kinds.last() != Some(&kind) {
                    kinds.push(kind);
                }
            }
            Ok(())
        }),
    );

    let copy_coord = Arc::clone(&coord);
    let upload_id = upload.upload_id.clone();
    let copy_thread = thread::spawn(move || {
        copy_coord.upload_part_copy(&UploadPartCopyRequest {
            source: copy_source(bucket, src_key, None),
            upload: multipart_object_request_with_expected_owner(
                bucket,
                dst_key,
                &upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: None,
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.advanced_exactly_by(&before_object_pg_proof, 2),
        "UploadPartCopy should have atomically created the stream and its generation, then appended before the part commit gate"
    );
    assert_eq!(
        pre_commit_kinds.lock().unwrap().as_slice(),
        &[
            MetadataCommandApplyTestKind::CreateStreamUpload,
            MetadataCommandApplyTestKind::AppendStreamSegment,
        ],
        "UploadPartCopy should apply the expected destination command prefix before the gated part commit"
    );

    let publishing_handle = runtime_handle.clone();
    let publication_thread = thread::spawn(move || {
        install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
    });
    handle.test_wait_until_route_publication_is_pending();

    gate.release();
    let part = copy_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &dst_object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "UploadPartCopy crossing an epoch change should append exactly one part commit after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "UploadPartCopy part commit should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "UploadPartCopy part commit should change the object-PG materialized state digest"
    );

    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                dst_key,
                &upload.upload_id,
                test_requester(),
                None,
            ),
            parts: &[CompletePart {
                part_number: 1,
                etag: part.etag,
                checksum: None,
            }],
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                dst_key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), source_payload);
}

#[test]
fn put_object_tags_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("put-object-tags-before-metadata-apply");

    let bucket = "put-tags-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"tagged-across-epoch",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::PutObjectMetadata {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let tag_coord = Arc::clone(&coord);
    let tag_thread = thread::spawn(move || {
        put_object_tags_test(
            &tag_coord,
            bucket,
            key,
            None,
            "<Tagging><TagSet><Tag><Key>epoch</Key><Value>changed</Value></Tag></TagSet></Tagging>",
            test_requester(),
            None,
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "tag update should not apply the object-PG metadata command before the pre-apply gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    tag_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "tag update crossing an epoch change should append exactly one object metadata command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "tag update command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "tag update command should change the object-PG materialized state digest"
    );

    let tags = get_object_tags_test(&coord, bucket, key, None, test_requester(), None).unwrap();
    let expected_tags = object_tag_set(
        "<Tagging><TagSet><Tag><Key>epoch</Key><Value>changed</Value></Tag></TagSet></Tagging>",
    )
    .to_xml();
    assert_eq!(tags.as_deref(), Some(expected_tags.as_str()));
}

#[test]
fn put_object_legal_hold_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("put-object-legal-hold-before-metadata-apply");

    let bucket = "put-legal-hold-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name(bucket),
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: true,
        })
        .unwrap();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"legal-hold-across-epoch",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::PutObjectMetadata {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let legal_hold_coord = Arc::clone(&coord);
    let legal_hold_thread = thread::spawn(move || {
        put_object_legal_hold_test(
            &legal_hold_coord,
            bucket,
            key,
            Some(put.version_id),
            LegalHoldStatus::On,
            test_requester(),
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "legal-hold update should not apply the object-PG metadata command before the pre-apply gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    legal_hold_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "legal-hold update crossing an epoch change should append exactly one object metadata command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "legal-hold update command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "legal-hold update command should change the object-PG materialized state digest"
    );

    let legal_hold =
        get_object_legal_hold_test(&coord, bucket, key, Some(put.version_id), test_requester())
            .unwrap();
    assert_eq!(legal_hold, Some(LegalHoldStatus::On));
}

#[test]
fn put_object_retention_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("put-object-retention-before-metadata-apply");

    let bucket = "put-retention-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name(bucket),
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: true,
        })
        .unwrap();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"retention-across-epoch",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::PutObjectMetadata {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let retention = ObjectRetention::new(
        ObjectLockMode::Governance,
        Coordinator::current_unix_millis().unwrap() + 3_600_000,
    )
    .unwrap();
    let retention_coord = Arc::clone(&coord);
    let retention_thread = thread::spawn(move || {
        put_object_retention_test(
            &retention_coord,
            bucket,
            key,
            Some(put.version_id),
            retention,
            false,
            test_requester(),
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "retention update should not apply the object-PG metadata command before the pre-apply gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    retention_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "retention update crossing an epoch change should append exactly one object metadata command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "retention update command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "retention update command should change the object-PG materialized state digest"
    );

    let fetched =
        get_object_retention_test(&coord, bucket, key, Some(put.version_id), test_requester())
            .unwrap();
    assert_eq!(fetched, Some(retention));
}

#[test]
fn put_object_acl_epoch_change_before_metadata_apply_commits_once_on_pinned_route() {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("put-object-acl-before-metadata-apply");

    let bucket = "put-acl-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord = Arc::new(
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap(),
    );
    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name(bucket),
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();
    coord
        .delete_bucket_public_access_block(&bucket_request_with_expected_owner(
            bucket,
            test_requester(),
            None,
        ))
        .unwrap();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"acl-across-epoch",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let object_key = trusted_object_key(key);
    let before_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();

    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = initial.test_install_before_object_metadata_command_primary_apply_hook(
        &bucket_name,
        &object_key,
        Arc::new(move |kind| {
            if kind == MetadataCommandApplyTestKind::PutObjectMetadata {
                gate_for_hook.wait_at(TOKEN);
            }
            Ok(())
        }),
    );

    let acl_coord = Arc::clone(&coord);
    let acl_thread = thread::spawn(move || {
        put_object_canned_acl_test(
            &acl_coord,
            bucket,
            key,
            Some(put.version_id),
            PutObjectAcl::PublicRead,
            test_requester(),
            None,
        )
    });

    gate.wait_until_arrived(TEST_EVENT_TIMEOUT);
    let paused_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        paused_object_pg_proof.is_same_position_as(&before_object_pg_proof),
        "ACL update should not apply the object-PG metadata command before the pre-apply gate"
    );

    let publication_thread =
        begin_next_epoch_runtime_map_publication_with_historical_routes(&runtime_handle);

    gate.release();
    acl_thread.join().unwrap().unwrap();
    publication_thread.join().unwrap();
    let after_object_pg_proof = initial
        .test_capture_object_metadata_command_state(&bucket_name, &object_key)
        .unwrap();
    assert!(
        after_object_pg_proof.advanced_exactly_by(&paused_object_pg_proof, 1),
        "ACL update crossing an epoch change should append exactly one object metadata command after the gate"
    );
    assert!(
        after_object_pg_proof.log_hash_changed_since(&before_object_pg_proof),
        "ACL update command should change the object-PG command-log hash"
    );
    assert!(
        after_object_pg_proof.state_digest_changed_since(&before_object_pg_proof),
        "ACL update command should change the object-PG materialized state digest"
    );

    let fetched = get_object_acl_test(
        &coord,
        bucket,
        key,
        Some(put.version_id),
        test_requester(),
        None,
    )
    .unwrap();
    assert_eq!(fetched.version_id, put.version_id);
    assert!(
        fetched.acl_grants.allows_all_users(AclPermission::Read),
        "public-read canned ACL must be visible after the route-crossing update"
    );
}

#[test]
fn get_object_epoch_change_after_read_snapshot_uses_pinned_route() {
    let bucket = "get-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"get-crosses-epoch-change",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), key.to_string())),
        after_object_read_snapshot: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let thread = thread::spawn(move || {
                install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("GetObject hook should start route publication")
        .join()
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"get-crosses-epoch-change");
}

#[test]
fn head_object_epoch_change_after_read_snapshot_uses_pinned_route() {
    let bucket = "head-epoch-change-bucket";
    let key = "key";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            data: b"head-crosses-epoch-change",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), key.to_string())),
        after_object_read_snapshot: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let thread = thread::spawn(move || {
                install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    let result = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("HeadObject hook should start route publication")
        .join()
        .unwrap();
    assert_eq!(result.size, b"head-crosses-epoch-change".len() as u64);
    assert_eq!(result.version_id, VersionId::Null);
}

#[test]
fn get_body_created_before_unix_data_pg_move_uses_retained_route_on_first_read() {
    let tmp = test_util::tempdir();
    let mut scenario = TestRetainedReadPgMoveScenario::new(tmp.path()).unwrap();
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            scenario.route_handle(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();

    let bucket = scenario.bucket().to_string();
    let key = scenario.key().to_string();
    coord
        .create_bucket_for_owner("default-owner", &bucket, false)
        .unwrap();
    let payload = b"coordinator remote unix read uses retained placement epoch";
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(&bucket, &key, test_requester(), None),
            data: payload,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    scenario.prepare_after_put(put.version_id).unwrap();

    let read = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                &bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    // Storage corrupts one owner-selected shard and moves the payload PG. The
    // response body was already created, so its first read must use the exact
    // retained route and reconstruct from parity after publication.
    scenario.corrupt_and_advance_after_body_created().unwrap();

    assert_eq!(read.body.read_all().unwrap(), payload);
    let head = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                &bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(head.size, payload.len() as u64);
    let listed = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(&bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    let listed_keys = listed
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(listed_keys, [key.as_str()]);
    assert!(!listed.is_truncated);
    let versions = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(&bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    let version_keys = versions
        .versions
        .iter()
        .map(|version| version.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(version_keys, [key.as_str()]);
    assert!(!versions.is_truncated);

    scenario.finish().unwrap();
}

fn cobblestone_body_uses_retained_route_after_unix_data_pg_move(
    sse_customer: Option<&crate::sse::SseCustomerRequest>,
) {
    let tmp = test_util::tempdir();
    let mut scenario = TestRetainedReadPgMoveScenario::new(tmp.path()).unwrap();
    let validator = sse_customer.map(|_| test_sse_customer_validator_config());
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            scenario.route_handle(),
            "us-east-1".to_string(),
            validator,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();

    let bucket = scenario.bucket().to_string();
    let key = scenario.key().to_string();
    coord
        .create_bucket_for_owner("default-owner", &bucket, false)
        .unwrap();
    if sse_customer.is_some() {
        enable_bucket_sse_c_test(&coord, &bucket, test_requester(), None).unwrap();
    }
    let payload: Vec<u8> = (0..(2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37))
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: match sse_customer {
                Some(request) => WriteEncryptionRequest::sse_customer(request),
                None => WriteEncryptionRequest::none(),
            },
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(&bucket, &key, test_requester(), None),
            data: &payload,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let persisted_codec = coord
        .storage_node()
        .test_observe_object_payload_codec(
            &trusted_bucket_name(&bucket),
            &trusted_object_key(&key),
            put.version_id,
        )
        .unwrap();
    assert!(persisted_codec.is_cobblestone_256_segment_v1());
    scenario.prepare_after_put(put.version_id).unwrap();

    let read = coord
        .get_object(&GetObjectRequest {
            sse_customer,
            object: object_version_request_with_expected_owner(
                &bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let range_start = (argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN - 3) as u64;
    let range_end = (argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 4) as u64;
    let range_read = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer,
            object: object_version_request_with_expected_owner(
                &bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range {
                start: range_start,
                end: range_end,
            },
            cond: NO_READ,
        })
        .unwrap();

    // The old-route data shard is corrupted after both bodies have captured
    // their exact subjects and leases. The bounded range read must use retained
    // Unix routing, discard its failed selected-record attempt, reconstruct from
    // the durable witness, and authenticate against the captured subject.
    scenario.corrupt_and_advance_after_body_created().unwrap();
    assert_eq!(
        range_read.body.read_all().unwrap(),
        payload[range_start as usize..=range_end as usize]
    );
    assert_eq!(read.body.read_all().unwrap(), payload);

    scenario.finish().unwrap();
}

#[test]
fn cobblestone_sse_s3_body_uses_retained_route_after_unix_data_pg_move() {
    cobblestone_body_uses_retained_route_after_unix_data_pg_move(None);
}

#[test]
fn cobblestone_sse_c_body_uses_retained_route_after_unix_data_pg_move() {
    let request = test_sse_customer_request();
    cobblestone_body_uses_retained_route_after_unix_data_pg_move(Some(&request));
}

#[test]
fn list_objects_epoch_change_before_storage_list_uses_pinned_route() {
    let bucket = "list-epoch-change-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let distinct_keys = find_keys_on_distinct_object_metadata_pgs(&coord, bucket, &["a/", "b/"]);
    let key_a = distinct_keys[0].clone();
    let key_b = distinct_keys[1].clone();
    let key_c = find_key_on_same_object_metadata_pg_as(&coord, bucket, &key_a, "c/");

    for key in [&key_a, &key_b, &key_c] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: key.as_bytes(),
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let _serial = LIST_OBJECTS_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_list_objects_test_hooks(ListObjectsTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_list: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let thread = thread::spawn(move || {
                install_next_epoch_runtime_map_with_historical_routes(&publishing_handle);
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
    });

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("listing hook should start route publication")
        .join()
        .unwrap();
    let keys = result
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(keys, [key_a.as_str(), key_b.as_str(), key_c.as_str()]);
    assert!(!result.is_truncated);
}

#[test]
fn list_objects_continuation_survives_epoch_change_between_pages() {
    let bucket = "list-continuation-epoch-change-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    for key in ["a/1", "a/2", "a/3", "a/4"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: key.as_bytes(),
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let first = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: Some("a/"),
            delimiter: None,
            continuation_token: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    let first_keys = first
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(first_keys, ["a/1", "a/2"]);
    assert!(first.is_truncated);
    assert_eq!(first.next_continuation_token.as_deref(), Some("a/2"));

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let second = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: Some("a/"),
            delimiter: None,
            continuation_token: first.next_continuation_token.as_deref(),
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    let second_keys = second
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(second_keys, ["a/3", "a/4"]);
    assert!(!second.is_truncated);
    assert_eq!(second.next_continuation_token, None);
}

#[test]
fn list_objects_paginates_global_order_when_smallest_keys_are_on_last_pg() {
    let bucket = "list-global-order-bucket";
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let key_groups =
        find_key_groups_in_object_metadata_scan_order(&coord, bucket, &["z/", "m/", "a/"], 4);
    let mut expected = Vec::new();
    for group in key_groups {
        for key in group {
            test_helpers::put_object(
                &coord,
                &PutObjectRequest {
                    encryption: WriteEncryptionRequest::none(),
                    policy_context: PutObjectPolicyContext::default(),
                    object_lock: ObjectLockState::default(),
                    object: object_request_with_expected_owner(
                        bucket,
                        &key,
                        test_requester(),
                        None,
                    ),
                    data: key.as_bytes(),
                    metadata: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    tags: None,
                    cond: NO_WRITE,
                    acl: NO_PUT_OBJECT_ACL.into(),
                },
            )
            .unwrap();
            expected.push(key);
        }
    }
    expected.sort();

    let mut actual = Vec::new();
    let mut continuation_token = None;
    loop {
        let page = coord
            .list_objects_v2(&ListObjectsV2Request {
                bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
                prefix: None,
                delimiter: None,
                continuation_token: continuation_token.as_deref(),
                max_keys: 2,
                requested_max_keys: Some(2),
            })
            .unwrap();
        actual.extend(page.objects.into_iter().map(|object| object.key));
        if !page.is_truncated {
            break;
        }
        continuation_token = page.next_continuation_token;
        assert!(continuation_token.is_some());
        assert!(actual.len() <= expected.len());
    }

    assert_eq!(actual, expected);
}

#[test]
fn list_multipart_uploads_paginates_global_order_when_smallest_keys_are_on_last_pg() {
    let bucket = "mpu-list-global-order-bucket";
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let key_groups =
        find_key_groups_in_object_metadata_scan_order(&coord, bucket, &["z/", "m/", "a/"], 4);
    let mut expected = Vec::new();
    for group in key_groups {
        for key in group {
            let upload = coord
                .create_multipart_upload(&CreateMultipartUploadRequest {
                    object: object_request_with_expected_owner(
                        bucket,
                        &key,
                        test_requester(),
                        None,
                    ),
                    metadata: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    tags: None,
                    checksum: None,
                    acl: NO_PUT_OBJECT_ACL.into(),
                    encryption: WriteEncryptionRequest::none(),
                    object_lock: ObjectLockState::default(),
                    policy_context: PutObjectPolicyContext::default(),
                })
                .unwrap();
            expected.push((key, upload.upload_id));
        }
    }
    expected.sort_by(|left, right| left.0.cmp(&right.0));

    let mut actual = Vec::new();
    let mut key_marker = None;
    let mut upload_id_marker = None;
    loop {
        let page = coord
            .list_multipart_uploads(&ListMultipartUploadsRequest {
                bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
                prefix: None,
                delimiter: None,
                key_marker: key_marker.as_deref(),
                upload_id_marker: upload_id_marker.clone(),
                max_uploads: 2,
            })
            .unwrap();
        actual.extend(
            page.uploads
                .into_iter()
                .map(|upload| (upload.key, upload.upload_id)),
        );
        if !page.is_truncated {
            break;
        }
        let Some(ListMultipartUploadsNextMarker::Upload { key, upload_id }) = page.next_marker
        else {
            panic!("truncated upload page must end at an upload marker");
        };
        key_marker = Some(key);
        upload_id_marker = Some(upload_id);
        assert!(actual.len() <= expected.len());
    }

    assert_eq!(actual, expected);
}

#[test]
fn list_objects_delimiter_continuation_survives_epoch_change_between_pages() {
    let bucket = "list-delimiter-continuation-epoch-change-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let distinct_keys = find_keys_on_distinct_object_metadata_pgs(&coord, bucket, &["a/", "b/"]);
    let key_a = distinct_keys[0].clone();
    let key_b = distinct_keys[1].clone();
    let key_c = find_key_on_same_object_metadata_pg_as(&coord, bucket, &key_a, "c/");
    let root_key = find_key_on_same_object_metadata_pg_as(&coord, bucket, &key_b, "z-root-");

    for key in [&key_a, &key_b, &key_c, &root_key] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: key.as_bytes(),
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let first = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert!(first.objects.is_empty());
    assert_eq!(first.common_prefixes, ["a/".to_string(), "b/".to_string()]);
    assert!(first.is_truncated);
    assert_eq!(first.next_continuation_token.as_deref(), Some("b/"));

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let second = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: first.next_continuation_token.as_deref(),
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    let second_keys = second
        .objects
        .iter()
        .map(|object| object.key.as_str())
        .collect::<Vec<_>>();
    assert_eq!(second.common_prefixes, ["c/".to_string()]);
    assert_eq!(second_keys, [root_key.as_str()]);
    assert!(!second.is_truncated);
    assert_eq!(second.next_continuation_token, None);
}

#[test]
fn read_and_list_fail_closed_while_object_metadata_pg_is_peering() {
    let bucket = "object-peering-read-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&coord, bucket, "peering-key");
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, test_requester(), None),
            data: b"must-not-be-served-from-peering-pg",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let current_epoch = runtime_handle
        .test_install_next_epoch_with_object_metadata_pg_peering(
            &trusted_bucket_name(bucket),
            &trusted_object_key(&key),
        )
        .unwrap();

    let assert_pg_not_active = |operation: &str, error: ServerError| {
        if matches!(operation, "GET" | "HEAD") {
            assert_pressure_evidence(&error, "store_topology_failure");
        } else {
            assert!(
                matches!(error, ServerError::SlowDown),
                "{operation} retains its legacy boundary at epoch {current_epoch:?}: {error:?}"
            );
        }
    };

    let get_error = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_pg_not_active("GET", get_error);

    let head_error = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_pg_not_active("HEAD", head_error);

    let list_error = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap_err();
    assert_pg_not_active("LIST", list_error);

    let version_list_error = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap_err();
    assert_pg_not_active("LIST versions", version_list_error);
}

#[test]
fn large_put_object_pins_runtime_map_after_stream_session_create() {
    let bucket = "large-put-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some(bucket.to_string()),
        after_loaded: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });

    let metadata = MetadataBlob::new();
    let data = vec![b'x'; INTERNAL_SEGMENT_SIZE + 1];
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "large", test_requester(), None),
            data: &data,
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("large PutObject hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "large",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), data);
}

#[test]
fn streaming_upload_part_pins_runtime_map_after_session_create() {
    let bucket = "stream-part-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let metadata = MetadataBlob::new();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, "key", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
        bucket: Some(bucket.to_string()),
        after_loaded: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..BucketWriteHandleTestHooks::default()
    });
    let data = b"streaming-upload-part-pinned-runtime-map";
    let part = test_helpers::upload_part(
        &coord,
        &test_helpers::UploadPartRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "key",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            data,
            claimed_checksum: None,
            sse_customer: None,
        },
    )
    .unwrap();
    drop(_hook_guard);
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("UploadPart hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "key",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            parts: &[CompletePart {
                part_number: 1,
                etag: part.etag,
                checksum: None,
            }],
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), data);
}

#[test]
fn complete_multipart_upload_pins_runtime_map_between_snapshot_and_commit() {
    let bucket = "complete-multipart-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let (upload_id, parts) = create_upload_with_parts(
        &coord,
        bucket,
        "key",
        &[(1, b"complete-multipart-pinned-runtime-map")],
    );
    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), "key".to_string())),
        after_multipart_complete_pre_commit: Some(Arc::new(move || {
            let install_handle = hook_runtime_handle.clone();
            let install_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                install_handle.install(install_candidate).unwrap();
            });
            hook_handle.test_wait_until_route_publication_is_pending();
            *hook_publication_thread.lock().unwrap() = Some(thread);
        })),
        ..ReclamationTestHooks::default()
    });

    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("completion hook should start runtime-map publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let result = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        result.body.read_all().unwrap(),
        b"complete-multipart-pinned-runtime-map"
    );
}

#[test]
fn abort_multipart_upload_pins_runtime_map_after_auth_lookup() {
    let bucket = "abort-multipart-pinned-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let metadata = MetadataBlob::new();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, "key", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), "key".to_string())),
        after_abort_multipart_auth_lookup: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    coord
        .abort_multipart_upload(&multipart_object_request_with_expected_owner(
            bucket,
            "key",
            &upload.upload_id,
            test_requester(),
            None,
        ))
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("AbortMultipartUpload hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let err = coord
        .list_parts(&ListPartsRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "key",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number_marker: None,
            max_parts: 1000,
        })
        .unwrap_err();
    assert!(
        matches!(err, ServerError::NoSuchUpload { .. }),
        "expected pinned abort to remove upload from original map, got {err:?}"
    );
}

#[test]
fn abort_multipart_upload_pins_runtime_map_after_bucket_summary() {
    let bucket = "abort-multipart-bucket-summary-pinned";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let metadata = MetadataBlob::new();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, "key", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let candidate_tmp = test_util::tempdir();
    let candidate = make_dynamic_runtime_map_candidate(open_test_storage_cluster(
        candidate_tmp.path(),
        &[0, 1],
    ));
    let publication_thread = Arc::new(Mutex::new(None));
    let hook_publication_thread = Arc::clone(&publication_thread);
    let hook_handle = handle.clone();
    let hook_runtime_handle = runtime_handle.clone();
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), "key".to_string())),
        after_abort_multipart_bucket_summary: Some(Arc::new(move || {
            let publishing_handle = hook_runtime_handle.clone();
            let publishing_candidate = Arc::clone(&candidate);
            let thread = thread::spawn(move || {
                publishing_handle.install(publishing_candidate).unwrap();
            });
            *hook_publication_thread.lock().unwrap() = Some(thread);
            hook_handle.test_wait_until_route_publication_is_pending();
        })),
        ..ReclamationTestHooks::default()
    });

    coord
        .abort_multipart_upload(&multipart_object_request_with_expected_owner(
            bucket,
            "key",
            &upload.upload_id,
            test_requester(),
            None,
        ))
        .unwrap();
    publication_thread
        .lock()
        .unwrap()
        .take()
        .expect("AbortMultipartUpload hook should start route publication")
        .join()
        .unwrap();

    runtime_handle
        .install(make_dynamic_runtime_map_candidate(initial))
        .unwrap();
    let err = coord
        .list_parts(&ListPartsRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                "key",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number_marker: None,
            max_parts: 1000,
        })
        .unwrap_err();
    assert!(
        matches!(err, ServerError::NoSuchUpload { .. }),
        "expected pinned abort to remove upload from original map, got {err:?}"
    );
}

fn install_bucket_command_log_conflict_hook(
    storage_cluster: &Arc<StorageCluster>,
    bucket: &BucketName,
    kind: MetadataCommandApplyTestKind,
) -> storage::test_support::TestMetadataCommandApplyHookGuard {
    storage_cluster.test_install_bucket_metadata_command_log_conflict(bucket, kind)
}

fn install_object_command_log_conflict_hook(
    storage_cluster: &Arc<StorageCluster>,
    bucket: &BucketName,
    key: &ObjectKey,
    kind: MetadataCommandApplyTestKind,
) -> storage::test_support::TestMetadataCommandApplyHookGuard {
    storage_cluster.test_install_object_metadata_command_log_conflict(bucket, key, kind)
}

fn finalize_deleting_bucket_metadata_for_test(
    storage_cluster: &StorageCluster,
    bucket: &BucketName,
) {
    storage_cluster
        .test_finalize_deleting_bucket_metadata_if_present(bucket)
        .unwrap_or_else(|error| panic!("failed to finalize test bucket metadata: {error:?}"));
}

#[test]
fn lock_mutex_unpoisoned_recovers_after_panic() {
    let lock = Mutex::new(vec![1usize]);
    let poison_result = {
        let _panic_guard = SuppressExpectedTestPanic::enter();
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            let _guard = lock.lock().unwrap();
            panic!("poison mutex");
        }))
    };
    assert!(poison_result.is_err());

    lock_mutex_unpoisoned(&lock).push(2);
    assert_eq!(*lock_mutex_unpoisoned(&lock), vec![1, 2]);
}

#[test]
fn rwlock_helpers_recover_after_panic() {
    let lock = RwLock::new(HashMap::from([("bucket".to_string(), 1usize)]));
    let poison_result = {
        let _panic_guard = SuppressExpectedTestPanic::enter();
        std::panic::catch_unwind(AssertUnwindSafe(|| {
            let mut guard = lock.write().unwrap();
            guard.insert("poisoned".to_string(), 2);
            panic!("poison rwlock");
        }))
    };
    assert!(poison_result.is_err());

    write_rwlock_unpoisoned(&lock).insert("ok".to_string(), 3);
    let guard = read_rwlock_unpoisoned(&lock);
    assert_eq!(guard.get("bucket"), Some(&1));
    assert_eq!(guard.get("poisoned"), Some(&2));
    assert_eq!(guard.get("ok"), Some(&3));
}

#[test]
fn object_read_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let bucket = trusted_bucket_name("read-failure-bucket");
    let key = trusted_object_key("read-failure-key");
    let map = |kind, version_id, can_discover_missing| {
        Coordinator::map_object_read_snapshot_error(
            &bucket,
            &key,
            version_id,
            can_discover_missing,
            storage::test_support::object_read_failure_for_kind(kind),
        )
    };

    // A kind-only fixture has no positive source evidence. Compatibility may
    // remain busy, but neither pressure nor conditional mutation is established.
    for (kind, label) in [
        (
            storage::ObjectReadFailureKind::ResourceExhausted,
            "store_resource_exhausted",
        ),
        (
            storage::ObjectReadFailureKind::MetadataCommandContention,
            "object_generation_reservation_conflict",
        ),
        (
            storage::ObjectReadFailureKind::RetryableConvergence,
            "store_topology_failure",
        ),
    ] {
        assert_unclassified_busy_evidence(&map(kind, None, true), label);
    }

    assert!(matches!(
        map(storage::ObjectReadFailureKind::ObjectNotFound, None, false),
        ServerError::AccessDenied
    ));
    assert!(matches!(
        map(storage::ObjectReadFailureKind::ObjectNotFound, None, true),
        ServerError::ObjectNotFound {
            bucket: missing_bucket,
            key: missing_key,
        } if missing_bucket == bucket.as_str() && missing_key == key.as_str()
    ));
    let version_id = storage::VersionId::from_u64(7);
    assert!(matches!(
        map(
            storage::ObjectReadFailureKind::ObjectNotFound,
            Some(version_id),
            true,
        ),
        ServerError::VersionNotFound {
            bucket: missing_bucket,
            key: missing_key,
            version_id: missing_version,
        } if missing_bucket == bucket.as_str()
            && missing_key == key.as_str()
            && missing_version == version_id.to_string()
    ));
    assert_internal_evidence(
        &map(storage::ObjectReadFailureKind::InternalError, None, true),
        "store_internal_failure",
    );
}

#[test]
fn object_metadata_mutation_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let bucket = trusted_bucket_name("mutation-failure-bucket");
    let key = trusted_object_key("mutation-failure-key");
    let map = |kind, version_id, can_discover_missing| {
        Coordinator::map_object_metadata_mutation_access_error(
            &bucket,
            &key,
            version_id,
            can_discover_missing,
            storage::test_support::object_metadata_mutation_failure_for_kind(kind),
        )
    };

    for kind in [
        storage::ObjectMetadataMutationFailureKind::ResourceExhausted,
        storage::ObjectMetadataMutationFailureKind::MetadataCommandContention,
        storage::ObjectMetadataMutationFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind, None, true), ServerError::SlowDown));
    }

    assert!(matches!(
        map(
            storage::ObjectMetadataMutationFailureKind::ObjectNotFound,
            None,
            false,
        ),
        ServerError::AccessDenied
    ));
    assert!(matches!(
        map(
            storage::ObjectMetadataMutationFailureKind::ObjectNotFound,
            None,
            true,
        ),
        ServerError::ObjectNotFound {
            bucket: missing_bucket,
            key: missing_key,
        } if missing_bucket == bucket.as_str() && missing_key == key.as_str()
    ));
    let version_id = storage::VersionId::from_u64(7);
    assert!(matches!(
        map(
            storage::ObjectMetadataMutationFailureKind::ObjectNotFound,
            Some(version_id),
            true,
        ),
        ServerError::VersionNotFound {
            bucket: missing_bucket,
            key: missing_key,
            version_id: missing_version,
        } if missing_bucket == bucket.as_str()
            && missing_key == key.as_str()
            && missing_version == version_id.to_string()
    ));
    assert!(matches!(
        map(
            storage::ObjectMetadataMutationFailureKind::InternalError,
            None,
            true,
        ),
        ServerError::ObjectMetadataMutation(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn tagging_mutation_publication_knowledge_precedes_conflict_and_pressure() {
    let bucket = trusted_bucket_name("tagging-publication-bucket");
    let key = trusted_object_key("key");
    for publication in [
        storage::PutPublicationKnowledge::OutcomeUnconfirmed,
        storage::PutPublicationKnowledge::RecoveryOwned,
    ] {
        let (bucket_failure, object_failure) =
            storage::test_support::metadata_mutation_publication_failures(publication);
        assert_eq!(bucket_failure.publication_knowledge(), publication);
        assert_eq!(object_failure.publication_knowledge(), publication);
        let bucket_error = Coordinator::map_bucket_tagging_mutation_failure(bucket_failure);
        assert_eq!(bucket_error.http_status(), 500);
        assert_eq!(bucket_error.s3_error_code(), "InternalError");
        assert!(matches!(bucket_error, ServerError::BucketSnapshotLoad(_)));

        let object_error = Coordinator::map_object_tagging_mutation_failure(
            &bucket,
            &key,
            None,
            true,
            object_failure,
        );
        assert_eq!(object_error.http_status(), 500);
        assert_eq!(object_error.s3_error_code(), "InternalError");
        assert!(matches!(
            object_error,
            ServerError::ObjectMetadataMutation(_)
        ));

        let (bucket_failure, object_failure) =
            storage::test_support::metadata_mutation_publication_failures(publication);
        let bucket_delete_error = Coordinator::map_bucket_tagging_mutation_failure(bucket_failure);
        assert_eq!(bucket_delete_error.http_status(), 500);
        assert!(matches!(
            bucket_delete_error,
            ServerError::BucketSnapshotLoad(_)
        ));
        let object_delete_error = Coordinator::map_object_tagging_mutation_failure(
            &bucket,
            &key,
            None,
            true,
            object_failure,
        );
        assert_eq!(object_delete_error.http_status(), 500);
        assert!(matches!(
            object_delete_error,
            ServerError::ObjectMetadataMutation(_)
        ));
    }
}

#[test]
fn tagging_mutation_requires_pressure_evidence_before_returning_slow_down() {
    let bucket = trusted_bucket_name("tagging-pressure-bucket");
    let key = trusted_object_key("key");
    let (bucket_failure, object_failure) =
        storage::test_support::metadata_mutation_publication_failures(
            storage::PutPublicationKnowledge::Unspecified,
        );
    assert_eq!(
        bucket_failure.execution_cause(),
        storage::StorageExecutionCause::Pressure(storage::StoragePressureCause::RetryWorkExhausted)
    );
    assert_eq!(
        object_failure.execution_cause(),
        storage::StorageExecutionCause::Pressure(storage::StoragePressureCause::RetryWorkExhausted)
    );
    let bucket_error = Coordinator::map_bucket_tagging_mutation_failure(bucket_failure);
    let object_error =
        Coordinator::map_object_tagging_mutation_failure(&bucket, &key, None, true, object_failure);
    for error in [bucket_error, object_error] {
        assert_eq!(error.http_status(), 503);
        assert_eq!(error.s3_error_code(), "SlowDown");
    }

    let bucket_failure = storage::test_support::bucket_snapshot_load_failure_for_kind(
        storage::BucketSnapshotLoadFailureKind::MetadataCommandContention,
    );
    let object_failure = storage::test_support::object_metadata_mutation_failure_for_kind(
        storage::ObjectMetadataMutationFailureKind::MetadataCommandContention,
    );
    let bucket_error = Coordinator::map_bucket_tagging_mutation_failure(bucket_failure);
    let object_error =
        Coordinator::map_object_tagging_mutation_failure(&bucket, &key, None, true, object_failure);
    for error in [bucket_error, object_error] {
        assert_eq!(error.http_status(), 500);
        assert_eq!(error.s3_error_code(), "InternalError");
    }
}

#[test]
fn tagging_mutation_conflict_requires_producer_owned_evidence() {
    let bucket = trusted_bucket_name("tagging-conflict-bucket");
    let key = trusted_object_key("key");
    let (bucket_failure, object_failure) =
        storage::test_support::tagging_mutation_conflict_failures();
    assert_eq!(
        bucket_failure.publication_knowledge(),
        storage::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(
        object_failure.publication_knowledge(),
        storage::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(
        bucket_failure.diagnostic_cause_label(),
        "conflicting_pending_bucket_tagging"
    );
    assert_eq!(
        object_failure.diagnostic_cause_label(),
        "conflicting_pending_object_tagging"
    );
    let bucket_error = Coordinator::map_bucket_tagging_mutation_failure(bucket_failure);
    let object_error =
        Coordinator::map_object_tagging_mutation_failure(&bucket, &key, None, true, object_failure);
    for error in [bucket_error, object_error] {
        assert_eq!(error.http_status(), 409);
        assert_eq!(error.s3_error_code(), "OperationAborted");
    }
}

#[test]
fn direct_put_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_direct_put_failure(storage::test_support::direct_put_failure_for_kind(
            kind,
        ))
    };

    for (kind, label) in [
        (
            storage::DirectPutFailureKind::ResourceExhausted,
            "store_resource_exhausted",
        ),
        (
            storage::DirectPutFailureKind::MetadataCommandContention,
            "object_generation_reservation_conflict",
        ),
        (
            storage::DirectPutFailureKind::RetryableConvergence,
            "store_topology_failure",
        ),
    ] {
        assert_unclassified_busy_evidence(&map(kind), label);
    }
    assert_snapshot_invalidation_evidence(&map(
        storage::DirectPutFailureKind::SnapshotReinspectionConflict,
    ));
    assert_internal_evidence(
        &map(storage::DirectPutFailureKind::InternalError),
        "store_internal_failure",
    );
}

#[test]
fn detached_put_mutations_cannot_supply_conditional_conflict_evidence() {
    let (direct, stream) = storage::test_support::observed_put_mutation_failures();
    for error in [
        Coordinator::map_direct_put_failure(direct),
        Coordinator::map_stream_upload_failure(stream),
    ] {
        let ServerError::Execution(failure) = error else {
            panic!("missing execution evidence: {error:?}");
        };
        assert_eq!(
            failure.storage_cause(),
            storage::StorageExecutionCause::ObservedObjectMutation {
                work_exhausted: true
            }
        );
        assert_eq!(
            failure.publication_knowledge(),
            storage::PutPublicationKnowledge::PublicationExcluded
        );
        assert_eq!(failure.conditional_subject(), None);
        assert_eq!(
            failure.cause(),
            ExecutionCause::Common(UnconditionalCause::Pressure)
        );
    }
}

#[test]
fn object_metadata_listing_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_object_metadata_listing_failure(
            storage::test_support::object_metadata_listing_failure_for_kind(kind),
        )
    };

    for kind in [
        storage::ObjectMetadataListingFailureKind::ResourceExhausted,
        storage::ObjectMetadataListingFailureKind::MetadataCommandContention,
        storage::ObjectMetadataListingFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    assert!(matches!(
        map(storage::ObjectMetadataListingFailureKind::InternalError),
        ServerError::ObjectMetadataListing(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn multipart_management_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let upload_id = trusted_upload_id("multipart-management-mapping");
    let map = |kind| {
        Coordinator::map_multipart_management_failure(
            &upload_id,
            storage::test_support::multipart_management_failure_for_kind(kind),
        )
    };

    assert!(matches!(
        map(storage::MultipartManagementFailureKind::NoSuchUpload),
        ServerError::NoSuchUpload { upload_id: mapped }
            if mapped == upload_id.as_str()
    ));
    for kind in [
        storage::MultipartManagementFailureKind::ResourceExhausted,
        storage::MultipartManagementFailureKind::MetadataCommandContention,
        storage::MultipartManagementFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    assert!(matches!(
        map(storage::MultipartManagementFailureKind::InternalError),
        ServerError::MultipartManagement(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn multipart_completion_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let upload_id = trusted_upload_id("multipart-completion-mapping");
    let map = |kind| {
        Coordinator::map_multipart_completion_failure(
            &upload_id,
            storage::test_support::multipart_completion_failure_for_kind(kind),
        )
    };

    assert!(matches!(
        map(storage::MultipartCompletionFailureKind::NoSuchUpload),
        ServerError::NoSuchUpload { upload_id: mapped }
            if mapped == upload_id.as_str()
    ));
    assert!(matches!(
        map(storage::MultipartCompletionFailureKind::PartNotFound),
        ServerError::InvalidPart { part_number: 7 }
    ));
    assert!(matches!(
        map(storage::MultipartCompletionFailureKind::StaleSnapshot),
        ServerError::OperationAborted
    ));
    for kind in [
        storage::MultipartCompletionFailureKind::ResourceExhausted,
        storage::MultipartCompletionFailureKind::MetadataCommandContention,
        storage::MultipartCompletionFailureKind::PrepublicationBarrierExhausted,
        storage::MultipartCompletionFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    for kind in [
        storage::MultipartCompletionFailureKind::ConditionalRequestConflict,
        storage::MultipartCompletionFailureKind::InternalError,
    ] {
        assert!(matches!(map(kind), ServerError::MultipartCompletion(_)));
    }
}

#[test]
fn stream_upload_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_stream_upload_failure(
            storage::test_support::stream_upload_failure_for_kind(kind),
        )
    };

    assert_snapshot_invalidation_evidence(&map(
        storage::StreamUploadFailureKind::SnapshotReinspectionConflict,
    ));
    assert_pressure_evidence(
        &map(storage::StreamUploadFailureKind::ResourceExhausted),
        "store_resource_exhausted",
    );
    assert_unclassified_busy_evidence(
        &map(storage::StreamUploadFailureKind::MetadataCommandContention),
        "store_metadata_command_contention",
    );
    assert_pressure_evidence(
        &map(storage::StreamUploadFailureKind::RetryableConvergence),
        "store_topology_failure",
    );
    assert!(matches!(
        map(storage::StreamUploadFailureKind::NoSuchUpload),
        ServerError::NoSuchUpload { upload_id }
            if upload_id == "opaque-test-upload-id"
    ));
    assert!(matches!(
        map(storage::StreamUploadFailureKind::SegmentConflict),
        ServerError::InvalidRequest { reason }
            if reason == "stream segment index already exists"
    ));
    assert!(matches!(
        map(storage::StreamUploadFailureKind::InvalidRequest),
        ServerError::InvalidRequest { reason }
            if reason == "opaque test invalid request"
    ));
    for kind in [
        storage::StreamUploadFailureKind::SessionNotFound,
        storage::StreamUploadFailureKind::SessionNotInProgress,
        storage::StreamUploadFailureKind::InternalError,
    ] {
        let ServerError::StreamUpload(failure) = map(kind) else {
            panic!("missing opaque stream failure")
        };
        assert_eq!(failure.kind(), kind);
        assert_eq!(
            failure.execution_cause(),
            storage::StorageExecutionCause::Unclassified
        );
        assert_eq!(
            failure.publication_knowledge(),
            storage::PutPublicationKnowledge::Unspecified
        );
        assert_eq!(
            failure.diagnostic_cause_label(),
            if kind == storage::StreamUploadFailureKind::InternalError {
                "store_io_failure"
            } else {
                "metadata_failure"
            }
        );
    }

    let upload_id = trusted_upload_id("upload-part-stream-mapping");
    for kind in [
        storage::StreamUploadFailureKind::SessionNotFound,
        storage::StreamUploadFailureKind::SessionNotInProgress,
    ] {
        assert!(matches!(
            Coordinator::map_upload_part_stream_error(
                &upload_id,
                storage::test_support::stream_upload_failure_for_kind(kind),
            ),
            ServerError::NoSuchUpload { upload_id: mapped }
                if mapped.as_str() == upload_id.as_str()
        ));
    }
}

#[test]
fn stale_bucket_metadata_command_maps_to_slow_down() {
    let error = storage::test_support::bucket_snapshot_load_failure_for_kind(
        storage::BucketSnapshotLoadFailureKind::MetadataCommandContention,
    );
    assert_unclassified_busy_evidence(
        &Coordinator::map_bucket_snapshot_load_error(error),
        "metadata_failure",
    );

    let error = storage::test_support::bucket_snapshot_load_failure_for_kind(
        storage::BucketSnapshotLoadFailureKind::MetadataCommandContention,
    );
    assert_unclassified_busy_evidence(
        &BucketHandleLoader::map_bucket_snapshot_error(error),
        "metadata_failure",
    );
}

#[test]
fn bucket_snapshot_object_reservation_conflicts_map_to_slow_down() {
    let version_conflict = storage::test_support::bucket_snapshot_load_failure_for_kind(
        storage::BucketSnapshotLoadFailureKind::MetadataCommandContention,
    );
    assert_unclassified_busy_evidence(
        &Coordinator::map_bucket_snapshot_load_error(version_conflict),
        "metadata_failure",
    );

    let generation_conflict = storage::test_support::bucket_snapshot_load_failure_for_kind(
        storage::BucketSnapshotLoadFailureKind::MetadataCommandContention,
    );
    assert_unclassified_busy_evidence(
        &BucketHandleLoader::map_bucket_snapshot_error(generation_conflict),
        "metadata_failure",
    );
}

#[test]
fn bucket_snapshot_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_bucket_snapshot_load_error(
            storage::test_support::bucket_snapshot_load_failure_for_kind(kind),
        )
    };

    assert_unclassified_busy_evidence(
        &map(storage::BucketSnapshotLoadFailureKind::SlowDown),
        "metadata_failure",
    );
    assert_unclassified_busy_evidence(
        &map(storage::BucketSnapshotLoadFailureKind::MetadataCommandContention),
        "metadata_failure",
    );
    assert!(matches!(
        map(storage::BucketSnapshotLoadFailureKind::BucketNotEmpty),
        ServerError::BucketNotEmpty
    ));
    let bucket = trusted_bucket_name("missing-snapshot-bucket");
    assert!(matches!(
        map(storage::BucketSnapshotLoadFailureKind::BucketNotFound {
            name: bucket.clone(),
        }),
        ServerError::BucketNotFound { name } if name == bucket.as_str()
    ));
    assert!(matches!(
        map(storage::BucketSnapshotLoadFailureKind::NoSuchUpload {
            upload_id: "missing-upload".to_string(),
        }),
        ServerError::NoSuchUpload { upload_id } if upload_id == "missing-upload"
    ));
    assert!(matches!(
        map(
            storage::BucketSnapshotLoadFailureKind::InvalidVersioningTransition {
                from: storage::BucketVersioningState::Suspended,
                to: storage::BucketVersioningState::Disabled,
            },
        ),
        ServerError::InvalidRequest { reason }
            if reason == "invalid versioning transition from Suspended to Disabled"
    ));
    assert_internal_evidence(
        &map(storage::BucketSnapshotLoadFailureKind::InternalError),
        "metadata_failure",
    );
}

#[test]
fn bucket_write_drain_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_bucket_write_drain_failure(
            storage::test_support::bucket_write_drain_failure_for_kind(kind),
        )
    };

    assert!(matches!(
        map(storage::BucketWriteDrainFailureKind::OperationAborted),
        ServerError::OperationAborted
    ));
    assert!(matches!(
        map(storage::BucketWriteDrainFailureKind::SlowDown),
        ServerError::SlowDown
    ));
    assert!(matches!(
        map(storage::BucketWriteDrainFailureKind::BucketNotEmpty),
        ServerError::BucketNotEmpty
    ));
    let name = trusted_bucket_name("missing-drain-bucket");
    assert!(matches!(
        map(storage::BucketWriteDrainFailureKind::BucketNotFound {
            name: name.clone()
        }),
        ServerError::BucketNotFound { name: mapped } if mapped == name.as_str()
    ));
    assert!(matches!(
        map(storage::BucketWriteDrainFailureKind::InternalError),
        ServerError::BucketWriteDrain(_)
    ));
}

#[test]
fn bucket_listing_failure_kinds_map_exhaustively_to_s3_outcomes() {
    let map = |kind| {
        Coordinator::map_bucket_listing_failure(
            storage::test_support::bucket_listing_failure_for_kind(kind),
        )
    };

    for kind in [
        storage::BucketListingFailureKind::ResourceExhausted,
        storage::BucketListingFailureKind::MetadataCommandContention,
        storage::BucketListingFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    assert!(matches!(
        map(storage::BucketListingFailureKind::InternalError),
        ServerError::BucketListing(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn lifecycle_maintenance_failure_kinds_map_exhaustively_to_runtime_outcomes() {
    let map = |kind| {
        ReadRuntime::map_lifecycle_maintenance_failure(
            storage::test_support::lifecycle_maintenance_failure_for_kind(kind),
        )
    };

    for kind in [
        storage::LifecycleMaintenanceFailureKind::ResourceExhausted,
        storage::LifecycleMaintenanceFailureKind::MetadataCommandContention,
        storage::LifecycleMaintenanceFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    assert!(matches!(
        map(storage::LifecycleMaintenanceFailureKind::InternalError),
        ServerError::LifecycleMaintenance(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn lifecycle_mutation_failure_kinds_map_exhaustively_to_runtime_outcomes() {
    let map = |kind| {
        ReadRuntime::map_lifecycle_mutation_failure(
            storage::test_support::lifecycle_mutation_failure_for_kind(kind),
        )
    };

    for kind in [
        storage::LifecycleMutationFailureKind::ResourceExhausted,
        storage::LifecycleMutationFailureKind::MetadataCommandContention,
        storage::LifecycleMutationFailureKind::RetryableConvergence,
    ] {
        assert!(matches!(map(kind), ServerError::SlowDown));
    }
    assert!(matches!(
        map(storage::LifecycleMutationFailureKind::InternalError),
        ServerError::LifecycleMutation(error)
            if error.diagnostic_cause_label() == "store_internal_failure"
    ));
}

#[test]
fn bucket_write_drain_failure_flight_record_redacts_storage_diagnostic() {
    let request_id = "request-bucket-drain-diagnostic-redaction";
    let _attached = observability::AttachedTrace::new(observability::TraceContext::from_ids(
        observability::TraceContextIds {
            trace_id: "trace-bucket-drain-diagnostic-redaction".to_string(),
            request_id: request_id.to_string(),
        },
    ));
    let error = storage::test_support::bucket_write_drain_failure_for_kind(
        storage::BucketWriteDrainFailureKind::InternalError,
    );

    super::bucket::emit_bucket_delete_begin_failed(
        &trusted_bucket_name("bounded-diagnostic-bucket"),
        11,
        29,
        &error,
    );

    let records = observability::flight_recorder_snapshot();
    let record = records
        .iter()
        .rev()
        .find(|record| {
            record.request_id == request_id && record.event == "bucket_delete_begin_failed"
        })
        .expect("bucket drain failure should be recorded");
    assert!(record.detail.contains("cause_label=metadata_failure"));
    assert!(!record.detail.contains("error="));
}

#[track_caller]
fn assert_pressure_evidence(error: &ServerError, label: &str) {
    let ServerError::Execution(failure) = error else {
        panic!("missing retained execution evidence: {error:?}")
    };
    assert_eq!(
        failure.cause(),
        ExecutionCause::Common(UnconditionalCause::Pressure)
    );
    assert!(
        matches!(
            failure.storage_cause(),
            storage::StorageExecutionCause::Pressure(_)
        ),
        "{failure:?}"
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::Unspecified
    );
    assert_eq!(failure.diagnostic_cause_label(), label);
    assert!(failure.diagnostic_cause_chain().contains(label));
    assert_eq!(
        failure.legacy_disposition(),
        crate::error::LegacyExecutionDisposition::Busy
    );
}

#[track_caller]
fn assert_unclassified_busy_evidence(error: &ServerError, label: &str) {
    let ServerError::Execution(failure) = error else {
        panic!("missing retained execution evidence: {error:?}")
    };
    assert_eq!(
        failure.cause(),
        ExecutionCause::Common(UnconditionalCause::InternalFailure)
    );
    assert_eq!(
        failure.storage_cause(),
        storage::StorageExecutionCause::Unclassified
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::Unspecified
    );
    assert_eq!(failure.diagnostic_cause_label(), label);
    assert!(failure.diagnostic_cause_chain().contains(label));
    assert_eq!(
        failure.legacy_disposition(),
        crate::error::LegacyExecutionDisposition::Busy
    );
}

#[track_caller]
fn assert_optimistic_busy_evidence(error: &ServerError, label: &str) {
    let ServerError::Execution(failure) = error else {
        panic!("missing retained execution evidence: {error:?}")
    };
    assert_eq!(
        failure.cause(),
        ExecutionCause::Common(UnconditionalCause::InternalFailure)
    );
    assert_eq!(
        failure.storage_cause(),
        storage::StorageExecutionCause::OptimisticInvalidation
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::Unspecified
    );
    assert_eq!(failure.diagnostic_cause_label(), label);
    assert!(failure.diagnostic_cause_chain().contains(label));
    assert_eq!(
        failure.legacy_disposition(),
        crate::error::LegacyExecutionDisposition::Busy
    );
}

#[track_caller]
fn assert_snapshot_invalidation_evidence(error: &ServerError) {
    let ServerError::Execution(failure) = error else {
        panic!("missing retained execution evidence: {error:?}")
    };
    assert_eq!(
        failure.cause(),
        ExecutionCause::Common(UnconditionalCause::InternalFailure)
    );
    assert_eq!(
        failure.storage_cause(),
        storage::StorageExecutionCause::OptimisticInvalidation
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::PublicationExcluded
    );
    assert_eq!(
        failure.diagnostic_cause_label(),
        "snapshot_reinspection_conflict"
    );
    assert_eq!(
        failure.legacy_disposition(),
        crate::error::LegacyExecutionDisposition::Busy
    );
}

#[track_caller]
fn assert_internal_evidence(error: &ServerError, label: &str) {
    let (cause, publication) = match error {
        ServerError::Execution(failure) => {
            assert_eq!(
                failure.cause(),
                ExecutionCause::Common(UnconditionalCause::InternalFailure)
            );
            assert_eq!(
                failure.legacy_disposition(),
                crate::error::LegacyExecutionDisposition::InternalFailure
            );
            (failure.storage_cause(), failure.publication_knowledge())
        }
        ServerError::Store(failure) => {
            assert_eq!(failure.class(), storage::StoreOperationFailureClass::Other);
            (failure.execution_cause(), failure.publication_knowledge())
        }
        ServerError::ObjectRead(failure) => {
            assert_eq!(
                failure.kind(),
                storage::ObjectReadFailureKind::InternalError
            );
            (failure.execution_cause(), failure.publication_knowledge())
        }
        ServerError::BucketSnapshotLoad(failure) => {
            assert_eq!(
                *failure.kind(),
                storage::BucketSnapshotLoadFailureKind::InternalError
            );
            (failure.execution_cause(), failure.publication_knowledge())
        }
        _ => panic!("missing opaque internal failure: {error:?}"),
    };
    assert_eq!(cause, storage::StorageExecutionCause::Unclassified);
    assert_eq!(publication, storage::PutPublicationKnowledge::Unspecified);
    assert_eq!(error.diagnostic_cause_label(), label);
    assert!(error.diagnostic_cause_chain().contains(label));
    assert_eq!(error.http_status(), 500);
}

#[test]
fn semantic_storage_failure_classes_map_to_s3_outcomes() {
    for (class, label) in [
        (
            storage::StoreOperationFailureClass::ResourceExhausted,
            "store_resource_exhausted",
        ),
        (
            storage::StoreOperationFailureClass::RetryableConvergence,
            "store_topology_failure",
        ),
    ] {
        assert_pressure_evidence(
            &super::map_store_failure(
                storage::test_support::store_failure_for_operation_failure_class(class),
            ),
            label,
        );
    }
    assert_unclassified_busy_evidence(
        &super::map_store_failure(
            storage::test_support::store_failure_for_operation_failure_class(
                storage::StoreOperationFailureClass::MetadataCommandContention,
            ),
        ),
        "store_metadata_command_contention",
    );
    assert_internal_evidence(
        &super::map_store_failure(
            storage::test_support::store_failure_for_operation_failure_class(
                storage::StoreOperationFailureClass::Other,
            ),
        ),
        "store_not_found",
    );
    assert_unclassified_busy_evidence(
        &Coordinator::map_bucket_snapshot_load_error(
            storage::test_support::bucket_snapshot_load_failure_for_kind(
                storage::BucketSnapshotLoadFailureKind::SlowDown,
            ),
        ),
        "metadata_failure",
    );
    assert_unclassified_busy_evidence(
        &BucketHandleLoader::map_bucket_snapshot_error(
            storage::test_support::bucket_snapshot_load_failure_for_kind(
                storage::BucketSnapshotLoadFailureKind::SlowDown,
            ),
        ),
        "metadata_failure",
    );
    assert!(matches!(
        Coordinator::map_bucket_write_drain_failure(
            storage::test_support::bucket_write_drain_failure_for_kind(
                storage::BucketWriteDrainFailureKind::SlowDown,
            ),
        ),
        ServerError::SlowDown
    ));
}

#[test]
fn direct_put_payload_stale_shard_location_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let _hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &storage_cluster,
        Arc::new(|_| {
            Err(storage::test_support::payload_shard_write_retryable_convergence_failure())
        }),
    );

    let error = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "direct", test_requester(), None),
            data: b"direct payload",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");
}

#[test]
fn stream_put_payload_stale_shard_location_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let session_id = begin_stream_put_test(&coord, "bucket", "stream").unwrap();
    let hook = storage::test_support::install_payload_shard_write_attempt_hook(
        &storage_cluster,
        Arc::new(|_| {
            Err(storage::test_support::payload_shard_write_retryable_convergence_failure())
        }),
    );

    let error = coord
        .append_plaintext_stream_segment_for_test(
            "bucket",
            "stream",
            &session_id,
            0,
            b"stream payload",
        )
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");

    drop(hook);
    coord
        .abort_stream_put("bucket", "stream", &session_id)
        .unwrap();
}

#[test]
fn get_object_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"payload-read-overload",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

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

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn get_object_range_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"payload-range-read-overload",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

    let err = match coord.get_object_range(&GetObjectRangeRequest {
        sse_customer: None,
        object: object_version_request_with_expected_owner(
            "bucket",
            "key",
            None,
            test_requester(),
            None,
        ),
        range: ByteRange::Range { start: 0, end: 6 },
        cond: NO_READ,
    }) {
        Ok(result) => result.body.read_all().unwrap_err(),
        Err(err) => err,
    };

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn get_object_part_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let part = vec![0xAB; MIN_PART];
    let (upload_id, complete_parts) =
        create_upload_with_parts(&coord, "bucket", "key", &[(1, part.as_slice())]);
    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &complete_parts,
            sse_customer: None,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
        })
        .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

    let err = match coord.get_object_part(&GetObjectPartRequest {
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
    }) {
        Ok(result) => result.body.read_all().unwrap_err(),
        Err(err) => err,
    };

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn copy_object_source_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy-source-overload",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

    let err = coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap_err();

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn upload_part_copy_source_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"upload-part-copy-source-overload",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "dst", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

    let err = coord
        .upload_part_copy(&UploadPartCopyRequest {
            source: copy_source("bucket", "src", None),
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: None,
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
        .unwrap_err();

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn upload_part_copy_range_source_payload_read_resource_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"upload-part-copy-range-source-overload",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "dst", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let read_failure = storage_cluster.test_fail_payload_shard_reads_with_resource_exhaustion();

    let err = coord
        .upload_part_copy(&UploadPartCopyRequest {
            source: copy_source("bucket", "src", None),
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: Some((2, 12)),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
        .unwrap_err();

    assert_pressure_evidence(&err, "store_resource_exhausted");
    assert!(read_failure.invocation_count() > 0);
}

#[test]
fn phase_10_6_remote_frontend_worker_mode_enables_routed_workers() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);

    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_with_background_worker_mode(
            storage_cluster,
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::remote_frontend_phase_10_6(),
        )
        .unwrap();

    assert_eq!(
        coord.background_worker_mode_for_test(),
        BackgroundWorkerMode {
            object_reclaim_and_bucket_finalize: true,
            lifecycle: true,
            shard_scavenger: true,
            shard_repair: true,
            shard_backfill: true,
            stream_session: true,
            pending_metadata_command_recovery: false,
        }
    );
}

#[test]
fn frontend_coordinators_share_one_reclaim_sweeper_per_storage_handle() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let storage_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
    let first = setup_coordinator_with_only_reclaim_worker(
        storage_handle.clone(),
        Arc::clone(&storage_cluster),
    );
    let second =
        setup_coordinator_with_only_reclaim_worker(storage_handle, Arc::clone(&storage_cluster));

    assert!(
        Arc::ptr_eq(&first._reclaim_sweeper, &second._reclaim_sweeper),
        "coordinators over one process-local storage handle must not multiply durable scans"
    );
    drop(first);
    assert!(
        second._reclaim_sweeper.test_is_enabled(),
        "dropping one coordinator must leave the shared reclaim worker serving its peer"
    );
}

#[test]
fn reclaim_worker_rediscovers_capacity_deferred_root_while_idle() {
    check_capacity_deferred_reclaim(DeferredRoot::LeasedAtStartup);
}

#[test]
fn reclaim_worker_rediscovers_capacity_deferred_root_after_clean_scan() {
    check_capacity_deferred_reclaim(DeferredRoot::AfterCleanScan);
}

#[test]
fn reclaim_worker_refills_capacity_before_first_idle_poll() {
    check_capacity_deferred_reclaim(DeferredRoot::ReadyAtStartup);
}

enum DeferredRoot {
    LeasedAtStartup,
    ReadyAtStartup,
    AfterCleanScan,
}

fn check_capacity_deferred_reclaim(scenario: DeferredRoot) {
    const TOKEN: DeterministicFaultToken =
        DeterministicFaultToken::new("reclaim-worker-idle-return");

    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 1]);
    let storage_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            storage_handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    let bucket = "bucket";
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let keys = find_keys_on_same_object_metadata_pg(
        &coord,
        bucket,
        &["first-", "second-", "capacity-deferred-"],
    );
    let bucket_name = trusted_bucket_name(bucket);
    let queue_deletes = || {
        let mut reclaim_roots = Vec::new();
        for key in &keys {
            test_helpers::put_object(
                &coord,
                &PutObjectRequest {
                    encryption: WriteEncryptionRequest::none(),
                    policy_context: PutObjectPolicyContext::default(),
                    object_lock: ObjectLockState::default(),
                    object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                    data: key.as_bytes(),
                    metadata: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    tags: None,
                    cond: NO_WRITE,
                    acl: NO_PUT_OBJECT_ACL.into(),
                },
            )
            .unwrap();
            let object_key = trusted_object_key(key);
            let reclaim_subject = storage::test_support::capture_object_payload_reclaim_subject(
                &storage_cluster,
                &bucket_name,
                &object_key,
                VersionId::Null,
            )
            .unwrap();
            coord
                .delete_object(&delete_object_request(
                    bucket,
                    key,
                    None,
                    test_requester(),
                    false,
                    NO_DELETE,
                ))
                .unwrap();
            reclaim_roots.push(reclaim_subject);
        }
        assert!(
            reclaim_roots.iter().all(|subject| {
                storage::test_support::object_payload_has_reclaim_root(&storage_cluster, subject)
                    .unwrap()
            }),
            "all durable roots must exist before releasing the worker"
        );

        reclaim_roots
    };
    let after_clean_scan = matches!(scenario, DeferredRoot::AfterCleanScan);
    let prepare = || {
        let roots = queue_deletes();
        // A raw lease blocks refill. Dropping it at the next idle poll
        // releases the root without sending the worker another queue hint.
        let lease = (!matches!(scenario, DeferredRoot::ReadyAtStartup)).then(|| {
            storage::test_support::acquire_object_payload_reclaim_lease(&storage_cluster, &roots[2])
                .unwrap()
        });
        (roots, lease)
    };
    let startup = (!after_clean_scan).then(prepare);
    let clean = DeterministicFaultGate::new(TOKEN);
    let clean_for_hook = Arc::clone(&clean);
    let first_idle = AtomicBool::new(after_clean_scan);
    let gate = DeterministicFaultGate::new(TOKEN);
    let gate_for_hook = Arc::clone(&gate);
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target_reclaim_worker_registry_key: Some(storage_cluster.process_local_registry_key()),
        reclaim_worker_durable_scan_delay_override: Some(Duration::from_secs(3_600)),
        after_reclaim_worker_idle_return: Some(Arc::new(move || {
            if first_idle.swap(false, Ordering::SeqCst) {
                clean_for_hook.wait_at(TOKEN);
            } else {
                gate_for_hook.wait_at(TOKEN);
            }
        })),
        ..ReclamationTestHooks::default()
    });
    let _worker =
        setup_coordinator_with_only_reclaim_worker(storage_handle, Arc::clone(&storage_cluster));
    let _gate_release_guard = gate.release_on_drop();
    let _clean_release_guard = clean.release_on_drop();
    let (reclaim_roots, lease) = startup.unwrap_or_else(|| {
        // A clean startup pass schedules the next safety scan an hour away.
        // Only capacity recovery can accelerate discovery after refill skips
        // the leased root.
        clean.wait_until_arrived(Duration::from_secs(10));
        let prepared = prepare();
        clean.release();
        prepared
    });
    gate.wait_until_arrived(Duration::from_secs(10));
    let root_presence = reclaim_roots
        .iter()
        .map(|subject| {
            storage::test_support::object_payload_has_reclaim_root(&storage_cluster, subject)
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        root_presence,
        [false, false, lease.is_some()],
        "only a leased root should survive the first idle poll after deletion"
    );
    drop(lease);
    gate.release();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = reclaim_roots
            .iter()
            .filter(|subject| {
                storage::test_support::object_payload_has_reclaim_root(&storage_cluster, subject)
                    .unwrap()
            })
            .count();
        if remaining == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "idle reclaim worker left {remaining} durable roots stranded"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn put_object_effective_policy_context_derives_explicit_sse_s3() {
    let metadata = MetadataBlob::default();
    let system_metadata = SystemMetadata::default();
    let request = PutObjectRequest {
        object: object_request("bucket", "key", test_requester()),
        data: b"body",
        metadata: &metadata,
        system_metadata: &system_metadata,
        tags: None,
        cond: NO_WRITE,
        acl: PutObjectWriteAcl::None,
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::managed(ManagedEncryptionAlgorithm::Aes256),
    };

    assert_eq!(
        request
            .effective_policy_context()
            .unwrap()
            .managed_encryption,
        Some(ManagedEncryptionAlgorithm::Aes256)
    );
}

#[test]
fn put_object_effective_policy_context_overrides_conflicting_encryption_fields() {
    let metadata = MetadataBlob::default();
    let system_metadata = SystemMetadata::default();
    let sse_customer = test_sse_customer_request();
    let request = PutObjectRequest {
        object: object_request("bucket", "key", test_requester()),
        data: b"body",
        metadata: &metadata,
        system_metadata: &system_metadata,
        tags: None,
        cond: NO_WRITE,
        acl: PutObjectWriteAcl::None,
        policy_context: PutObjectPolicyContext::default()
            .with_managed_encryption(Some(ManagedEncryptionAlgorithm::Aes256)),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::sse_customer(&sse_customer),
    };

    let policy_context = request.effective_policy_context().unwrap();
    assert_eq!(policy_context.managed_encryption, None);
    assert_eq!(
        policy_context.sse_customer_algorithm,
        Some(SSE_CUSTOMER_ALGORITHM)
    );
}

#[test]
fn create_multipart_effective_policy_context_derives_explicit_sse_s3() {
    let metadata = MetadataBlob::default();
    let system_metadata = SystemMetadata::default();
    let request = CreateMultipartUploadRequest {
        object: object_request("bucket", "key", test_requester()),
        metadata: &metadata,
        system_metadata: &system_metadata,
        tags: None,
        checksum: None,
        acl: PutObjectWriteAcl::None,
        policy_context: PutObjectPolicyContext::default(),
        object_lock: ObjectLockState::default(),
        encryption: WriteEncryptionRequest::managed(ManagedEncryptionAlgorithm::Aes256),
    };

    assert_eq!(
        request
            .effective_policy_context()
            .unwrap()
            .managed_encryption,
        Some(ManagedEncryptionAlgorithm::Aes256)
    );
}

#[test]
fn begin_stream_put_effective_policy_context_uses_request_encryption() {
    let sse_customer = test_sse_customer_request();
    let cleared = WriteEncryptionRequest::none().with_policy_context(
        PutObjectPolicyContext::default()
            .with_managed_encryption(Some(ManagedEncryptionAlgorithm::Aes256))
            .with_sse_customer_algorithm(Some("AES256"))
            .with_default_canned_acl(PutObjectWriteAcl::None.policy_condition_value()),
    );
    assert_eq!(cleared.managed_encryption, None);
    assert_eq!(cleared.sse_customer_algorithm, None);

    let sse_c = WriteEncryptionRequest::sse_customer(&sse_customer).with_policy_context(
        PutObjectPolicyContext::default()
            .with_default_canned_acl(PutObjectWriteAcl::None.policy_condition_value()),
    );
    assert_eq!(sse_c.managed_encryption, None);
    assert_eq!(sse_c.sse_customer_algorithm, Some(SSE_CUSTOMER_ALGORITHM));
}

#[test]
fn write_encryption_request_rejects_conflicting_sse_c_and_sse_s3() {
    let sse_customer = test_sse_customer_request();
    let err = WriteEncryptionRequest::from_request_parts(
        Some(&sse_customer),
        Some(ManagedEncryptionAlgorithm::Aes256),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ServerError::InvalidArgument { reason }
            if reason == "x-amz-server-side-encryption may not be used with SSE-C headers"
    ));
}

#[test]
fn put_object_persists_explicit_object_owner_identity() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let owner_canonical_id = CanonicalUserId::from_principal("custom-object-owner");
    let owner = AccountIdentity::new("owner-a", owner_canonical_id.clone(), "Owner A");
    let requester = Requester::authenticated(owner.clone());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: requester.clone(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();

    let put = coord
        .put_object(&PutObjectRequest {
            object: object_request_with_expected_owner("bucket", "key", requester.clone(), None),
            data: b"hello",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let acl = get_object_acl_test(
        &coord,
        "bucket",
        "key",
        Some(put.version_id),
        requester,
        None,
    )
    .unwrap();
    assert_eq!(acl.owner_principal, owner.principal());
    assert_eq!(acl.owner_canonical_id, owner_canonical_id);
}

#[test]
fn direct_put_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitDirectPutObject,
    );

    let metadata = MetadataBlob::new();
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"first-write",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert_snapshot_invalidation_evidence(&err);
    drop(hook_guard);
}

#[test]
fn direct_put_generation_reservation_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectGeneration,
    );

    let metadata = MetadataBlob::new();
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"generation-reservation-conflict",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn direct_put_version_reservation_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    coord
        .put_bucket_versioning(&PutBucketVersioningRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            state: BucketVersioningState::Enabled,
        })
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectVersion,
    );

    let metadata = MetadataBlob::new();
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"version-reservation-conflict",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn create_bucket_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::CreateBucket,
    );

    let err = coord
        .create_bucket(&CreateBucketRequest {
            name: bucket,
            requester: test_requester(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn stream_put_begin_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CreateStreamUpload,
    );

    let err = begin_stream_put_test(&coord, "bucket", "key").unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn stream_put_begin_does_not_publish_standalone_generation_reservation() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectGeneration,
    );

    let before = storage_cluster
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();
    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let after = storage_cluster
        .test_capture_object_metadata_command_state(&bucket, &key)
        .unwrap();
    assert!(after.advanced_exactly_by(&before, 1));
    assert!(storage::test_support::stream_upload_session_exists(
        &storage_cluster,
        &bucket,
        &key,
        &session_id,
    )
    .unwrap());
    assert!(storage_cluster
        .test_stream_upload_reservation_exists(&bucket, &key, &session_id)
        .unwrap());
    drop(hook_guard);
}

#[test]
fn stream_put_finalize_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitDirectPutObject,
    );

    let metadata = MetadataBlob::new();
    let err = coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: checksum::crc64::checksum(b""),
            total_size: 0,
            metadata_blob: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap_err();
    assert_snapshot_invalidation_evidence(&err);
    drop(hook_guard);
}

#[test]
fn stream_put_finalize_version_reservation_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectVersion,
    );

    let metadata = MetadataBlob::new();
    let err = coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: checksum::crc64::checksum(b""),
            total_size: 0,
            metadata_blob: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: &WriteCondition::default(),
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn stream_put_finalize_retries_stale_snapshot_past_legacy_budget() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let competing_coord =
        setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let stream_body = b"stream body published after stale retry";
    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, stream_body)
        .unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let staged_payload = storage_cluster
        .test_capture_stream_upload_payload(&bucket, &key, &session_id)
        .unwrap();
    assert_eq!(staged_payload.segment_count(), 1);
    assert!(storage_cluster
        .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
        .unwrap());

    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let hook_guard = storage_cluster.test_install_before_stream_put_finalize_command_id_hook(
        Arc::new(move || {
            if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                return;
            }
            test_helpers::put_object(
                &competing_coord,
                &PutObjectRequest {
                    object: object_request("bucket", "key", test_requester()),
                    data: b"competing object",
                    metadata: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    tags: None,
                    cond: NO_WRITE,
                    acl: NO_PUT_OBJECT_ACL.into(),
                    encryption: WriteEncryptionRequest::none(),
                    policy_context: PutObjectPolicyContext::default(),
                    object_lock: ObjectLockState::default(),
                },
            )
            .unwrap();
            thread::sleep(Duration::from_millis(1_100));
        }),
    );

    let metadata = MetadataBlob::new();
    coord
        .finalize_stream_put(&FinalizeStreamPutRequest {
            object: object_request("bucket", "key", test_requester()),
            session_id: &session_id,
            crc64: checksum::crc64::checksum(stream_body),
            total_size: stream_body.len() as u64,
            metadata_blob: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            sse_customer: None,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            requested_object_lock: ObjectLockState::default(),
        })
        .unwrap();
    assert!(hook_ran.load(Ordering::SeqCst));
    drop(hook_guard);

    let current = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request("bucket", "key", None, test_requester()),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(current.body.read_all().unwrap(), stream_body);
    assert!(
        storage_cluster
            .test_stream_upload_payload_snapshot_is_fully_present(&staged_payload)
            .unwrap(),
        "successful finalization must preserve its published payload"
    );
    assert!(
        !storage::test_support::stream_upload_session_exists(
            &storage_cluster,
            &bucket,
            &key,
            &session_id,
        )
        .unwrap(),
        "successful finalization must remove the stream session"
    );
}

#[test]
fn copy_object_destination_create_stream_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy-source",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("dst");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CreateStreamUpload,
    );

    let err = coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
    assert_eq!(
        storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
        0,
        "failed CopyObject destination stream create must not leave stream uploads"
    );
}

#[test]
fn copy_object_destination_finalize_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy-source",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("dst");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitDirectPutObject,
    );

    let err = coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap_err();
    assert_snapshot_invalidation_evidence(&err);
    drop(hook_guard);
}

#[test]
fn copy_object_retries_stale_destination_past_legacy_budget_and_cleans_stream() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let competing_coord =
        setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy source published after stale retry",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_ran = Arc::new(AtomicBool::new(false));
    let hook_ran_for_closure = Arc::clone(&hook_ran);
    let hook_guard = storage_cluster.test_install_before_stream_put_finalize_command_id_hook(
        Arc::new(move || {
            if hook_ran_for_closure.swap(true, Ordering::SeqCst) {
                return;
            }
            test_helpers::put_object(
                &competing_coord,
                &PutObjectRequest {
                    object: object_request("bucket", "dst", test_requester()),
                    data: b"competing destination",
                    metadata: &MetadataBlob::new(),
                    system_metadata: &SystemMetadata::EMPTY,
                    tags: None,
                    cond: NO_WRITE,
                    acl: NO_PUT_OBJECT_ACL.into(),
                    encryption: WriteEncryptionRequest::none(),
                    policy_context: PutObjectPolicyContext::default(),
                    object_lock: ObjectLockState::default(),
                },
            )
            .unwrap();
            thread::sleep(Duration::from_millis(1_100));
        }),
    );

    coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap();
    assert!(hook_ran.load(Ordering::SeqCst));
    drop(hook_guard);

    let destination = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request("bucket", "dst", None, test_requester()),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        destination.body.read_all().unwrap(),
        b"copy source published after stale retry"
    );
    let source = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request("bucket", "src", None, test_requester()),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        source.body.read_all().unwrap(),
        b"copy source published after stale retry"
    );
    assert_eq!(
        storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
        0,
        "failed CopyObject must clean its destination stream"
    );
}

#[test]
fn copy_object_failure_retries_destination_stream_abort_cleanup() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"copy-source",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("dst");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = storage_cluster.test_install_object_metadata_command_log_conflict(
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitDirectPutObject,
    );
    let retained_abort_guard =
        storage_cluster.test_fail_retained_stream_abort_with_contention_for_attempts(2);

    let err = coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap_err();
    assert_snapshot_invalidation_evidence(&err);
    drop(hook_guard);
    assert_eq!(
        retained_abort_guard.invocation_count(),
        3,
        "CopyObject cleanup should retry two transient abort conflicts and then succeed"
    );
    drop(retained_abort_guard);
    assert_eq!(
        storage::test_support::stream_upload_session_count(&storage_cluster).unwrap(),
        0,
        "failed CopyObject must not leave stream uploads after retrying abort cleanup"
    );
}

#[test]
fn stream_append_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::AppendStreamSegment,
    );

    let err = coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session_id, 0, b"chunk")
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn stream_abort_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::AbortStreamUpload,
    );

    let err = coord
        .abort_stream_put("bucket", "key", &session_id)
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn put_bucket_versioning_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::PutBucketVersioning,
    );

    let err = put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn put_bucket_acl_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::PutBucketAcl,
    );

    let err =
        put_bucket_canned_acl_test(&coord, "bucket", BucketAcl::Private, test_requester(), None)
            .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn put_bucket_property_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::PutBucketProperty,
    );

    let err = put_bucket_public_access_block_test(
        &coord,
        "bucket",
        "<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>",
        test_requester(),
        None,
    )
    .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn put_bucket_subresource_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::PutBucketSubresource,
    );

    let cors = "<CORSConfiguration><CORSRule><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    let err = coord
        .put_bucket_cors(&put_bucket_config_request_with_expected_owner(
            "bucket",
            cors,
            test_requester(),
            None,
        ))
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn put_bucket_tagging_command_log_conflict_without_target_proof_stays_opaque() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::PutBucketSubresource,
    );

    let err = coord
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>foo</Key><Value>bar</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap_err();
    assert_eq!(err.http_status(), 500);
    assert_eq!(err.s3_error_code(), "InternalError");
    let ServerError::BucketSnapshotLoad(failure) = err else {
        panic!("expected retained bucket command-log evidence, got {err:?}");
    };
    assert_eq!(
        failure.execution_cause(),
        storage::StorageExecutionCause::OptimisticInvalidation
    );
    assert_eq!(
        failure.publication_knowledge(),
        storage::PutPublicationKnowledge::Unspecified
    );
    assert_eq!(
        failure.diagnostic_cause_label(),
        "store_metadata_command_contention"
    );
    drop(hook_guard);
}

#[test]
fn put_object_tagging_command_log_conflict_budget_exhaustion_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"tag-me",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::PutObjectMetadata,
    );

    let err = put_object_tags_test(
        &coord,
        "bucket",
        "key",
        None,
        "<Tagging><TagSet><Tag><Key>foo</Key><Value>bar</Value></Tag></TagSet></Tagging>",
        test_requester(),
        None,
    )
    .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected retry-budget pressure to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn delete_object_version_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"delete-me",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::DeleteObjectVersion,
    );

    let err = coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected delete object command conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn delete_objects_entry_maps_command_log_conflict_to_slow_down_error() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"delete-me",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::DeleteObjectVersion,
    );

    let entries = [DeleteEntry {
        key,
        version_id: None,
        cond: DeleteCondition::None,
    }];
    let result = coord
        .delete_objects(&DeleteObjectsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            entries: &entries,
            bypass_governance: false,
        })
        .unwrap();
    assert!(
        result.deleted.is_empty(),
        "failed delete entry must not be reported as deleted: {result:?}"
    );
    assert_eq!(result.errors.len(), 1);
    assert_eq!(result.errors[0].key, "key");
    assert_eq!(result.errors[0].code, "SlowDown");
    drop(hook_guard);
}

#[test]
fn delete_object_marker_insert_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::InsertDeleteMarker,
    );

    let err = coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected delete marker command conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn delete_object_marker_version_reservation_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectVersion,
    );

    let err = coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected delete marker version reservation conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn conditional_delete_maps_metadata_command_budget_exhaustion_to_slow_down() {
    let error = Coordinator::map_delete_object_pg_action_error(
        storage::test_support::object_metadata_mutation_failure_for_kind(
            storage::ObjectMetadataMutationFailureKind::MetadataCommandContention,
        ),
    );
    assert!(matches!(error, ServerError::SlowDown));

    let error = Coordinator::map_delete_object_pg_action_error(
        storage::test_support::object_metadata_mutation_failure_for_kind(
            storage::ObjectMetadataMutationFailureKind::MetadataCommandContention,
        ),
    );
    assert!(matches!(error, ServerError::SlowDown));

    let error = Coordinator::map_delete_object_pg_action_error(
        storage::test_support::object_metadata_mutation_failure_for_kind(
            storage::ObjectMetadataMutationFailureKind::RetryableConvergence,
        ),
    );
    assert!(matches!(error, ServerError::SlowDown));
}

#[test]
fn conditional_delete_marker_version_reservation_conflict_is_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"original",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectVersion,
    );
    let cond = DeleteCondition::IfMatch(put.etag.into());
    let error = coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            &cond,
        ))
        .unwrap_err();
    assert!(matches!(error, ServerError::SlowDown));
    drop(hook_guard);

    let versions = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: Some("key"),
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 100,
            requested_max_keys: Some(100),
        })
        .unwrap();
    assert_eq!(versions.versions.len(), 1);
    assert!(!versions.versions[0].is_delete_marker);
}

#[test]
fn create_multipart_upload_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CreateMultipartUpload,
    );

    let metadata = MetadataBlob::new();
    let err = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request("bucket", "key", test_requester()),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn complete_multipart_upload_request_maps_command_log_conflict_to_operation_aborted() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let (upload_id, parts) = create_upload_with_parts(&coord, "bucket", "key", &[(1, b"part1")]);
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitMultipartObject,
    );

    let err = coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap_err();
    assert!(
        matches!(err, ServerError::OperationAborted),
        "expected CompleteMultipartUpload command conflict to map to OperationAborted, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn complete_multipart_upload_prepublication_barrier_exhaustion_is_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(storage_cluster);
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let (upload_id, parts) = create_upload_with_parts(&coord, "bucket", "key", &[(1, b"part1")]);
    let failures = Arc::new(AtomicUsize::new(0));
    let failures_hook = Arc::clone(&failures);
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some(("bucket".to_string(), "key".to_string())),
        multipart_complete_commit_failure: Some(Arc::new(move || {
            failures_hook.fetch_add(1, Ordering::SeqCst);
            Some(storage::MultipartCompletionFailureKind::PrepublicationBarrierExhausted)
        })),
        ..ReclamationTestHooks::default()
    });

    let error = coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap_err();

    assert!(matches!(error, ServerError::SlowDown));
    assert_eq!(error.http_status(), 503);
    assert_eq!(error.s3_error_code(), "SlowDown");
    assert_eq!(
        failures.load(Ordering::SeqCst),
        1,
        "pre-publication exhaustion must not enter terminal reauthorization"
    );
}

#[test]
fn complete_multipart_upload_version_reservation_maps_command_log_conflict_to_operation_aborted() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let (upload_id, parts) = create_upload_with_parts(&coord, "bucket", "key", &[(1, b"part1")]);
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::ReserveObjectVersion,
    );

    let err = coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap_err();
    assert!(
        matches!(err, ServerError::OperationAborted),
        "expected CompleteMultipartUpload version reservation conflict to map to OperationAborted, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn upload_part_append_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    let create = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request("bucket", "key", test_requester()),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();
    let session = begin_stream_part_test(&coord, "bucket", "key", &create.upload_id, 1).unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::AppendStreamSegment,
    );

    let err = coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session.session_id, 0, b"part")
        .unwrap_err();
    assert_optimistic_busy_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn upload_part_finalize_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    let create = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request("bucket", "key", test_requester()),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();
    let session = begin_stream_part_test(&coord, "bucket", "key", &create.upload_id, 1).unwrap();
    let data = b"part";
    coord
        .append_plaintext_stream_segment_for_test("bucket", "key", &session.session_id, 0, data)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitStreamPart,
    );

    let err = coord
        .finalize_stream_part(FinalizeStreamPartRequest {
            upload: multipart_object_request("bucket", "key", &create.upload_id, test_requester()),
            session_id: &session.session_id,
            part_number: 1,
            crc64: checksum::crc64::checksum(data),
            total_size: data.len() as u64,
            claimed_checksum: None,
            computed_checksum: None,
        })
        .unwrap_err();
    assert_pressure_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn upload_part_copy_destination_finalize_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data: b"upload-part-copy-source",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "dst", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("dst");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::CommitStreamPart,
    );

    let err = coord
        .upload_part_copy(&UploadPartCopyRequest {
            source: copy_source("bucket", "src", None),
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: None,
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
        .unwrap_err();
    assert_pressure_evidence(&err, "store_metadata_command_contention");
    drop(hook_guard);
}

#[test]
fn abort_multipart_upload_request_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let (upload_id, _parts) = create_upload_with_parts(&coord, "bucket", "key", &[(1, b"part1")]);
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::AbortMultipartUpload,
    );

    let err = coord
        .abort_multipart_upload(&multipart_object_request_with_expected_owner(
            "bucket",
            "key",
            &upload_id,
            test_requester(),
            None,
        ))
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected AbortMultipartUpload command conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn delete_bucket_begin_request_maps_command_log_conflict_to_operation_aborted() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_bucket_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        MetadataCommandApplyTestKind::MarkBucketDeleting,
    );

    let err = delete_bucket_test(&coord, "bucket").unwrap_err();
    assert!(
        matches!(err, ServerError::OperationAborted),
        "expected DeleteBucket begin command conflict to map to OperationAborted, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn bucket_delete_finalizer_expired_route_map_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let (upload_id, parts) = create_upload_with_parts(&coord, "bucket", "key", &[(1, b"part1")]);
    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();
    coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();
    delete_bucket_test(&coord, "bucket").unwrap();

    let bucket = trusted_bucket_name("bucket");
    let expired_cluster = process_local_cluster_with_route_map_validity(
        &storage_cluster,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let expired_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            expired_cluster,
        );
    let err = expired_coord
        .read_runtime()
        .try_finalize_bucket_delete_for(&bucket)
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected bucket delete finalizer route-map expiry to map to SlowDown, got {err:?}"
    );
}

#[test]
fn bucket_delete_finalizer_route_map_expiry_after_claim_releases_claim() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-finalizer-mid-expired-route-map";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    delete_bucket_test(&coord, bucket).unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let valid_until = storage::clock::wall_time_millis().saturating_add(250);
    let expiring_cluster = process_local_cluster_with_route_map_validity(
        &storage_cluster,
        RouteMapValidity::until_ms(valid_until).unwrap(),
    );
    let expiring_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            expiring_cluster,
        );

    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(bucket_name.clone()),
        after_bucket_delete_finalize_claim: Some(Arc::new(move || {
            while storage::clock::wall_time_millis() <= valid_until {
                thread::sleep(Duration::from_millis(5));
            }
        })),
        ..BucketScopedTestHooks::default()
    });

    let err = expiring_coord
        .read_runtime()
        .try_finalize_bucket_delete_for(&bucket_name)
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected bucket delete finalizer mid-claim route-map expiry to map to SlowDown, got {err:?}"
    );
    drop(_hook_guard);

    assert_eq!(
        storage_cluster
            .try_finalize_bucket_delete(&bucket_name)
            .unwrap(),
        storage::BucketDeleteFinalizeOutcome::Finalized,
        "mid-claim route-map expiry must release the finalizer claim for a fresh retry"
    );
}

#[test]
fn bucket_delete_finalizer_stale_metadata_route_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    delete_bucket_test(&coord, "bucket").unwrap();

    let bucket = trusted_bucket_name("bucket");
    let stale_cluster = same_epoch_cluster_with_stale_current_pg_routes(&storage_cluster);
    let storage_err = stale_cluster
        .try_finalize_bucket_delete(&bucket)
        .unwrap_err();
    assert!(
        matches!(
            storage_err.kind(),
            storage::BucketWriteDrainFailureKind::SlowDown
        ),
        "fixture should exercise StaleMetadataRoute, got {storage_err:?}"
    );

    let stale_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            stale_cluster,
        );
    let err = stale_coord
        .read_runtime()
        .try_finalize_bucket_delete_for(&bucket)
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected bucket delete finalizer stale metadata route to map to SlowDown, got {err:?}"
    );
}

#[test]
fn lifecycle_current_expiry_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_lifecycle_sweeper(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        "bucket",
        "<LifecycleConfiguration><Rule><ID>expire</ID><Filter><Prefix/></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();

    let metadata = MetadataBlob::new();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"expire-me",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let version_id = put.version_id;
    let bucket_incarnation_generation = coord
        .storage_node()
        .head_bucket_info(&bucket)
        .unwrap()
        .bucket_incarnation_generation;
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::DeleteObjectVersion,
    );

    let err = coord
        .read_runtime()
        .expire_current_object_if_due(
            &bucket,
            &key,
            version_id,
            bucket_incarnation_generation,
            u64::MAX,
        )
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected lifecycle current expiry command conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn lifecycle_abort_multipart_maps_command_log_conflict_to_slow_down() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_lifecycle_sweeper(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_lifecycle_test(
        &coord,
        "bucket",
        "<LifecycleConfiguration><Rule><ID>abort-mpu</ID><Filter><Prefix>logs/</Prefix></Filter><Status>Enabled</Status><AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        test_requester(),
        None,
    )
    .unwrap();

    let metadata = MetadataBlob::new();
    let create = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request("bucket", "logs/app", test_requester()),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("logs/app");
    let bucket_incarnation_generation = coord
        .storage_node()
        .head_bucket_info(&bucket)
        .unwrap()
        .bucket_incarnation_generation;
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let hook_guard = install_object_command_log_conflict_hook(
        &storage_cluster,
        &bucket,
        &key,
        MetadataCommandApplyTestKind::AbortMultipartUpload,
    );

    let err = coord
        .read_runtime()
        .abort_multipart_upload_if_due(
            &bucket,
            &key,
            &create.upload_id,
            bucket_incarnation_generation,
            u64::MAX,
        )
        .unwrap_err();
    assert!(
        matches!(err, ServerError::SlowDown),
        "expected lifecycle multipart abort command conflict to map to SlowDown, got {err:?}"
    );
    drop(hook_guard);
}

#[test]
fn direct_put_primary_preapply_io_after_witness_converges_before_success() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let fail_once = Arc::new(AtomicBool::new(true));
    let fail_once_hook = Arc::clone(&fail_once);
    let hook_guard = storage_cluster
        .test_install_before_object_metadata_command_primary_apply_hook(
            &bucket,
            &key,
            Arc::new(move |kind| {
                if kind == MetadataCommandApplyTestKind::CommitDirectPutObject
                    && fail_once_hook.swap(false, Ordering::SeqCst)
                {
                    return Err(storage::test_support::injected_internal_storage_failure());
                }
                Ok(())
            }),
        );

    let metadata = MetadataBlob::new();
    let first = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"first-write",
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    assert_eq!(first.version_id, VersionId::Null);
    assert!(!fail_once.load(Ordering::SeqCst));
    drop(hook_guard);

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
    assert_eq!(get.body.read_all().unwrap(), b"first-write");
}

#[test]
fn delete_marker_persists_explicit_owner_identity() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let owner_canonical_id = CanonicalUserId::from_principal("custom-delete-owner");
    let owner = AccountIdentity::new("owner-a", owner_canonical_id.clone(), "Owner A");
    let requester = Requester::authenticated(owner.clone());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: requester.clone(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        requester.clone(),
        None,
    )
    .unwrap();
    coord
        .put_object(&PutObjectRequest {
            object: object_request_with_expected_owner("bucket", "key", requester.clone(), None),
            data: b"hello",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap();

    let deleted = coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            requester.clone(),
            false,
            NO_DELETE,
        ))
        .unwrap();

    let marker_version_id = deleted
        .version_id
        .expect("versioned delete should return the new marker version ID");
    assert!(deleted.delete_marker);
    let expected_owner =
        OwnerIdentity::new(owner.principal().to_string(), owner_canonical_id.clone());
    assert!(coord
        .storage_node()
        .test_delete_marker_version_has_owner(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            marker_version_id,
            &expected_owner,
        )
        .unwrap());
}

#[test]
fn multipart_upload_and_complete_persist_explicit_owner_identity() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let owner_canonical_id = CanonicalUserId::from_principal("custom-mpu-owner");
    let owner = AccountIdentity::new("owner-a", owner_canonical_id.clone(), "Owner A");
    let requester = Requester::authenticated(owner.clone());
    let expected_owner =
        OwnerIdentity::new(owner.principal().to_string(), owner_canonical_id.clone());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: requester.clone(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();

    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "key", requester.clone(), None),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,

            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    assert!(storage::test_support::multipart_upload_has_owners(
        &coord.storage_node(),
        &trusted_bucket_name("bucket"),
        &trusted_object_key("key"),
        &upload.upload_id,
        &expected_owner,
        &expected_owner,
    )
    .unwrap());

    test_helpers::upload_part(
        &coord,
        &UploadPartRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload.upload_id,
                requester.clone(),
                None,
            ),
            part_number: 1,
            data: b"multipart-data",
            claimed_checksum: None,

            sse_customer: None,
        },
    )
    .unwrap();

    let completed = coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &upload.upload_id,
                requester.clone(),
                None,
            ),
            parts: &[CompletePart {
                part_number: 1,
                etag: format_etag(checksum::crc64::checksum(b"multipart-data")),
                checksum: None,
            }],
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        })
        .unwrap();

    let acl = get_object_acl_test(
        &coord,
        "bucket",
        "key",
        Some(completed.version_id),
        requester,
        None,
    )
    .unwrap();
    assert_eq!(acl.owner_principal, owner.principal());
    assert_eq!(acl.owner_canonical_id, owner_canonical_id);
}

#[test]
fn create_multipart_upload_bucket_owner_preferred_promotes_bucket_owner_with_full_control_acl() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let bucket_owner = AccountIdentity::new(
        "owner-a",
        CanonicalUserId::from_principal("bucket-owner-canonical"),
        "Bucket Owner",
    );
    let writer = AccountIdentity::new(
        "writer-a",
        CanonicalUserId::from_principal("writer-canonical"),
        "Writer",
    );

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: Requester::authenticated(bucket_owner.clone()),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();
    coord
        .delete_bucket_public_access_block(&bucket_request_with_expected_owner(
            "bucket",
            Requester::authenticated(bucket_owner.clone()),
            None,
        ))
        .unwrap();
    put_bucket_canned_acl_test(
        &coord,
        "bucket",
        BucketAcl::PublicReadWrite,
        Requester::authenticated(bucket_owner.clone()),
        None,
    )
    .unwrap();
    put_bucket_ownership_controls_test(&coord,
            "bucket",
            "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerPreferred</ObjectOwnership></Rule></OwnershipControls>",
            Requester::authenticated(bucket_owner.clone()), None)
        .unwrap();

    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(
                "bucket",
                "key",
                Requester::authenticated(writer.clone()),
                None,
            ),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,

            acl: PutObjectAcl::BucketOwnerFullControl.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    assert!(storage::test_support::multipart_upload_has_owners(
        &coord.storage_node(),
        &trusted_bucket_name("bucket"),
        &trusted_object_key("key"),
        &upload.upload_id,
        &OwnerIdentity::new(
            writer.principal().to_string(),
            writer.canonical_user_id().clone(),
        ),
        &OwnerIdentity::new(
            bucket_owner.principal().to_string(),
            bucket_owner.canonical_user_id().clone(),
        ),
    )
    .unwrap());
}

#[test]
fn create_bucket_idempotent_create_does_not_overwrite_ownership_controls() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();

    let err = coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::BucketAlreadyOwnedByYou));

    let controls = get_bucket_ownership_controls_test(
        &coord,
        "bucket",
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        controls,
        BucketOwnershipControls {
            object_ownership: BucketObjectOwnership::ObjectWriter,
        }
    );
}

#[test]
fn create_bucket_rejects_public_read_with_owner_enforced() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::Canned(BucketAcl::PublicRead),
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::InvalidBucketAclWithObjectOwnership
    ));
}

#[test]
fn create_bucket_rejects_public_read_with_object_writer() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::Canned(BucketAcl::PublicRead),
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::InvalidBucketAclWithBlockPublicAccessError
    ));
}

#[test]
fn create_bucket_allows_default_private_with_owner_enforced() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap();

    let controls = get_bucket_ownership_controls_test(
        &coord,
        "bucket",
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        controls,
        BucketOwnershipControls {
            object_ownership: BucketObjectOwnership::BucketOwnerEnforced,
        }
    );
}

#[test]
fn get_bucket_acl_bucket_owner_enforced_allows_same_account_owner_view() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let bucket_owner = AccountIdentity::new(
        "arn:aws:iam::111122223333:root",
        CanonicalUserId::from_principal("bucket-owner-acl-canonical"),
        "Bucket Owner",
    );
    let same_account_user = AccountIdentity::new(
        "arn:aws:iam::111122223333:user/reader",
        CanonicalUserId::from_principal("bucket-same-account-acl-canonical"),
        "Same Account Reader",
    );
    let owner_requester = Requester::authenticated(bucket_owner.clone());
    let same_account_requester = Requester::authenticated_owner_account_admin(same_account_user);

    create_bucket_for_owner_with_flags(
        &coord,
        bucket_owner.principal(),
        bucket_owner.canonical_user_id(),
        "bucket",
        false,
        false,
        false,
    )
    .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        "bucket",
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();

    let boe_acl = get_bucket_acl_test(&coord, "bucket", same_account_requester, None).unwrap();
    assert_eq!(
        boe_acl.owner_canonical_id,
        bucket_owner.canonical_user_id().clone()
    );
    assert_eq!(boe_acl.acl_grants.iter().count(), 1);
    assert!(boe_acl.acl_grants.iter().any(|grant| {
        grant
            == &AclGrant::new(
                AclGrantee::CanonicalUser(bucket_owner.canonical_user_id().clone()),
                AclPermission::FullControl,
            )
    }));
}

#[test]
fn authorize_get_bucket_acl_bucket_owner_enforced_allows_same_account_owner_view() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let bucket_owner = AccountIdentity::new(
        "arn:aws:iam::111122223333:root",
        CanonicalUserId::from_principal("bucket-owner-acl-canonical"),
        "Bucket Owner",
    );
    let same_account_user = AccountIdentity::new(
        "arn:aws:iam::111122223333:user/reader",
        CanonicalUserId::from_principal("bucket-same-account-acl-canonical"),
        "Same Account Reader",
    );
    let owner_requester = Requester::authenticated(bucket_owner.clone());
    let same_account_requester = Requester::authenticated_owner_account_admin(same_account_user);

    create_bucket_for_owner_with_flags(
        &coord,
        bucket_owner.principal(),
        bucket_owner.canonical_user_id(),
        "bucket",
        false,
        false,
        false,
    )
    .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        "bucket",
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester,
        None,
    )
    .unwrap();

    let authorized = coord
        .authorize_get_bucket_acl(&bucket_request_with_expected_owner(
            "bucket",
            same_account_requester,
            None,
        ))
        .unwrap();
    assert_eq!(
        authorized.result.owner_canonical_id,
        bucket_owner.canonical_user_id().clone()
    );
    assert_eq!(authorized.result.acl_grants.iter().count(), 1);
    assert!(authorized.result.acl_grants.iter().any(|grant| {
        grant
            == &AclGrant::new(
                AclGrantee::CanonicalUser(bucket_owner.canonical_user_id().clone()),
                AclPermission::FullControl,
            )
    }));
}

#[test]
fn create_bucket_rejects_explicit_private_with_owner_enforced() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: test_helpers::requester("owner-a"),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::Canned(BucketAcl::Private),
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::InvalidBucketAclWithObjectOwnership
    ));
}

#[test]
fn create_bucket_persists_explicit_grants() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let owner = AccountIdentity::new(
        "owner-a",
        CanonicalUserId::from_principal("owner-create-grants-canonical"),
        "Owner A",
    );
    let writer = AccountIdentity::new(
        "writer-a",
        CanonicalUserId::from_principal("writer-create-grants-canonical"),
        "Writer A",
    );
    let owner_requester = Requester::authenticated(owner.clone());
    let writer_requester = Requester::authenticated(writer.clone());

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: owner_requester.clone(),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::Grants(AclGrants::new(vec![
                AclGrant::new(
                    AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
                    AclPermission::Read,
                ),
                AclGrant::new(
                    AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
                    AclPermission::Write,
                ),
                AclGrant::new(
                    AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
                    AclPermission::ReadAcp,
                ),
                AclGrant::new(
                    AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
                    AclPermission::WriteAcp,
                ),
                AclGrant::new(
                    AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
                    AclPermission::FullControl,
                ),
            ])),
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();

    let acl = get_bucket_acl_test(&coord, "bucket", owner_requester.clone(), None).unwrap();
    assert!(grants_contain(
        &acl.acl_grants,
        &AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
        AclPermission::Read,
    ));
    assert!(grants_contain(
        &acl.acl_grants,
        &AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
        AclPermission::Write,
    ));
    assert!(grants_contain(
        &acl.acl_grants,
        &AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
        AclPermission::ReadAcp,
    ));
    assert!(grants_contain(
        &acl.acl_grants,
        &AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
        AclPermission::WriteAcp,
    ));
    assert!(grants_contain(
        &acl.acl_grants,
        &AclGrantee::CanonicalUser(writer.canonical_user_id().clone()),
        AclPermission::FullControl,
    ));
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", writer_requester, None),
            data: b"granted-write",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
}

#[test]
fn list_buckets_with_sparse_pg_topology() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 2, 5]);
    let coord = setup_same_process_coordinator_with_storage_cluster(storage_cluster);
    let bucket = "bucket-sparse";
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let names: Vec<String> = coord
        .list_buckets(&ListBucketsRequest {
            requester: test_helpers::requester("default-owner"),
        })
        .unwrap()
        .into_iter()
        .map(|b| b.name.into_string())
        .collect();
    assert_eq!(names, vec![bucket]);
}

#[test]
fn list_objects_with_sparse_pg_topology() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 2, 5]);
    let coord = setup_same_process_coordinator_with_storage_cluster(storage_cluster);
    let bucket = "bucket-sparse";
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let resp = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert!(resp.objects.is_empty());
}

#[test]
fn list_object_versions_with_sparse_pg_topology() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 2, 5]);
    let coord = setup_same_process_coordinator_with_storage_cluster(storage_cluster);
    let bucket = "bucket-sparse";
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let resp = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert!(resp.versions.is_empty());
}

#[test]
fn list_object_versions_clamps_oversized_max_keys() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    for index in 0..1005 {
        let key = format!("key-{index:04}");
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
                data: b"value",
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let resp = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 5000,
            requested_max_keys: Some(5000),
        })
        .unwrap();

    assert_eq!(resp.versions.len(), 1000);
    assert!(resp.is_truncated);
    assert_eq!(resp.next_key_marker.as_deref(), Some("key-0999"));
    assert_eq!(resp.next_version_id_marker, Some(VersionId::from_u64(1)));
}

#[test]
fn list_object_versions_paginates_across_pgs() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 2, 5]);
    let coord = setup_same_process_coordinator_with_storage_cluster(storage_cluster);
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let keys = find_keys_on_distinct_object_metadata_pgs(&coord, "bucket", &["a", "b", "c"]);
    let [key_a, key_b, key_c]: [String; 3] = keys
        .try_into()
        .unwrap_or_else(|_| panic!("expected three object keys on distinct metadata PGs"));

    let older_a = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", &key_a, test_requester(), None),
            data: b"older-a",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let newer_a = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", &key_a, test_requester(), None),
            data: b"newer-a",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", &key_b, test_requester(), None),
            data: b"value-b",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", &key_c, test_requester(), None),
            data: b"value-c",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let first_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(first_page.versions.len(), 2);
    assert_eq!(first_page.versions[0].key, key_a);
    assert_eq!(first_page.versions[0].version_id, newer_a.version_id);
    assert_eq!(first_page.versions[1].key, key_a);
    assert_eq!(first_page.versions[1].version_id, older_a.version_id);
    assert!(first_page.versions[0].is_latest);
    assert!(!first_page.versions[1].is_latest);
    assert!(first_page.is_truncated);
    assert_eq!(first_page.next_key_marker.as_deref(), Some(key_a.as_str()));
    assert_eq!(first_page.next_version_id_marker, Some(older_a.version_id));

    let second_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: first_page.next_key_marker.as_deref(),
            version_id_marker: first_page.next_version_id_marker,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(second_page.versions.len(), 2);
    assert_eq!(second_page.versions[0].key, key_b);
    assert_eq!(second_page.versions[0].version_id, VersionId::from_u64(1));
    assert!(second_page.versions[0].is_latest);
    assert_eq!(second_page.versions[1].key, key_c);
    assert_eq!(second_page.versions[1].version_id, VersionId::from_u64(1));
    assert!(second_page.versions[1].is_latest);
    assert!(!second_page.is_truncated);
    assert_eq!(second_page.next_key_marker, None);
    assert_eq!(second_page.next_version_id_marker, None);
}

#[test]
fn list_object_versions_continuation_survives_epoch_change_between_pages() {
    let bucket = "version-continuation-epoch-change-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        bucket,
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    let distinct_keys = find_keys_on_distinct_object_metadata_pgs(&coord, bucket, &["a/", "b/"]);
    let key_a = distinct_keys[0].clone();
    let key_b = distinct_keys[1].clone();

    let older_a = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key_a, test_requester(), None),
            data: b"older-a",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let newer_a = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key_a, test_requester(), None),
            data: b"newer-a",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key_b, test_requester(), None),
            data: b"value-b",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let first_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            version_id_marker: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(first_page.versions.len(), 2);
    assert_eq!(first_page.versions[0].key, key_a);
    assert_eq!(first_page.versions[0].version_id, newer_a.version_id);
    assert_eq!(first_page.versions[1].key, key_a);
    assert_eq!(first_page.versions[1].version_id, older_a.version_id);
    assert!(first_page.is_truncated);
    assert_eq!(first_page.next_key_marker.as_deref(), Some(key_a.as_str()));
    assert_eq!(first_page.next_version_id_marker, Some(older_a.version_id));

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let second_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: first_page.next_key_marker.as_deref(),
            version_id_marker: first_page.next_version_id_marker,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(second_page.versions.len(), 1);
    assert_eq!(second_page.versions[0].key, key_b);
    assert_eq!(second_page.versions[0].version_id, VersionId::from_u64(1));
    assert!(second_page.versions[0].is_latest);
    assert!(!second_page.is_truncated);
    assert_eq!(second_page.next_key_marker, None);
    assert_eq!(second_page.next_version_id_marker, None);
}

#[test]
fn list_object_versions_with_delimiter_returns_common_prefixes() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    for key in ["dir/a", "dir/b", "z.txt"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", key, test_requester(), None),
                data: b"value",
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let result = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: None,
            version_id_marker: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();

    assert_eq!(result.common_prefixes, vec!["dir/".to_string()]);
    assert_eq!(result.versions.len(), 1);
    assert_eq!(result.versions[0].key, "z.txt");
    assert!(!result.is_truncated);
    assert_eq!(result.next_key_marker, None);
    assert_eq!(result.next_version_id_marker, None);
}

#[test]
fn list_object_versions_delimiter_paginates_common_prefixes() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    for key in ["dir/a", "dir/b", "z.txt"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", key, test_requester(), None),
                data: b"value",
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let first_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: None,
            version_id_marker: None,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(first_page.versions.is_empty());
    assert_eq!(first_page.common_prefixes, vec!["dir/".to_string()]);
    assert!(first_page.is_truncated);
    assert_eq!(first_page.next_key_marker.as_deref(), Some("dir/"));
    assert_eq!(first_page.next_version_id_marker, None);

    let second_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: first_page.next_key_marker.as_deref(),
            version_id_marker: first_page.next_version_id_marker,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(second_page.common_prefixes.is_empty());
    assert_eq!(second_page.versions.len(), 1);
    assert_eq!(second_page.versions[0].key, "z.txt");
    assert!(!second_page.is_truncated);
    assert_eq!(second_page.next_key_marker, None);
    assert_eq!(second_page.next_version_id_marker, None);
}

#[test]
fn list_object_versions_delimiter_continuation_survives_epoch_change_between_pages() {
    let bucket = "version-delimiter-continuation-epoch-change-bucket";
    let tmp = test_util::tempdir();
    let initial = open_dynamic_test_storage_cluster(tmp.path(), &[0, 1]);
    let (runtime_handle, handle) = test_dynamic_storage_route_handles(Arc::clone(&initial));
    let coord =
        Coordinator::new_with_managed_key_provider_for_storage_cluster_route_handle_with_background_worker_mode(
            handle.clone(),
            "us-east-1".to_string(),
            None,
            test_sse_s3_provider(),
            BackgroundWorkerMode::none(),
        )
        .unwrap();
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        bucket,
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    for key in ["dir/a", "dir/b", "z.txt"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner(bucket, key, test_requester(), None),
                data: b"value",
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let first_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: None,
            version_id_marker: None,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(first_page.versions.is_empty());
    assert_eq!(first_page.common_prefixes, vec!["dir/".to_string()]);
    assert!(first_page.is_truncated);
    assert_eq!(first_page.next_key_marker.as_deref(), Some("dir/"));
    assert_eq!(first_page.next_version_id_marker, None);

    install_same_store_next_epoch_runtime_map(&runtime_handle);

    let second_page = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: first_page.next_key_marker.as_deref(),
            version_id_marker: first_page.next_version_id_marker,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(second_page.common_prefixes.is_empty());
    assert_eq!(second_page.versions.len(), 1);
    assert_eq!(second_page.versions[0].key, "z.txt");
    assert!(!second_page.is_truncated);
    assert_eq!(second_page.next_key_marker, None);
    assert_eq!(second_page.next_version_id_marker, None);
}

#[test]
fn list_object_versions_delimiter_filters_common_prefix_at_or_before_key_marker() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let metadata = MetadataBlob::new();
    let system_metadata = SystemMetadata::EMPTY;

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_versioning_test(
        &coord,
        "bucket",
        BucketVersioningState::Enabled,
        test_requester(),
        None,
    )
    .unwrap();

    for key in ["allowed/again", "allowed/versioned", "z.txt"] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", key, test_requester(), None),
                data: b"value",
                metadata: &metadata,
                system_metadata: &system_metadata,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let result = coord
        .list_object_versions(&ListObjectVersionsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            key_marker: Some("allowed/again"),
            version_id_marker: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();

    assert!(result.common_prefixes.is_empty());
    assert_eq!(result.versions.len(), 1);
    assert_eq!(result.versions[0].key, "z.txt");
    assert!(!result.is_truncated);
}

#[test]
fn list_multipart_uploads_with_sparse_pg_topology() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 2, 5]);
    let coord = setup_same_process_coordinator_with_storage_cluster(storage_cluster);
    let bucket = "bucket-sparse";
    let key = "key-sparse";
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner(bucket, key, test_requester(), None),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let resp = coord
        .list_multipart_uploads(&ListMultipartUploadsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            prefix: None,
            delimiter: None,
            key_marker: None,
            upload_id_marker: None,
            max_uploads: 1000,
        })
        .unwrap();
    assert_eq!(resp.uploads.len(), 1);
    assert_eq!(resp.uploads[0].key, key);
}

#[test]
fn delete_nonempty_bucket_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let err = delete_bucket_test(&coord, "bucket").unwrap_err();
    assert!(matches!(err, ServerError::BucketNotEmpty));
}

#[test]
fn put_object_persists_tags_in_initial_write() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let tags_xml =
        "<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: Some(&object_tag_set(tags_xml)),
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let tags = get_object_tags_test(&coord, "bucket", "key", None, test_requester(), None).unwrap();
    let expected_tags = object_tag_set(tags_xml).to_xml();
    assert_eq!(tags.as_deref(), Some(expected_tags.as_str()));
}

#[test]
fn put_object_with_tags_allows_same_account_owner_account() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let same_account_canonical_id = CanonicalUserId::from_principal("111122223333");
    let bucket_owner = AccountIdentity::new(
        "arn:aws:iam::111122223333:root",
        same_account_canonical_id.clone(),
        "Bucket Owner",
    );
    let same_account_account_principal = AccountIdentity::new(
        "111122223333",
        same_account_canonical_id,
        "Same Account Owner Principal",
    );

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name("bucket"),
            requester: Requester::authenticated(bucket_owner.clone()),
            namespace: BucketNamespace::Global,
            acl: CreateBucketAcl::DefaultPrivate,
            ownership: BucketObjectOwnership::ObjectWriter,
            object_lock_enabled: false,
        })
        .unwrap();

    let tags_xml =
        "<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "key",
                Requester::authenticated_owner_account_admin(same_account_account_principal),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: Some(&object_tag_set(tags_xml)),
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let tags = get_object_tags_test(
        &coord,
        "bucket",
        "key",
        None,
        Requester::authenticated(bucket_owner),
        None,
    )
    .unwrap();
    let expected_tags = object_tag_set(tags_xml).to_xml();
    assert_eq!(tags.as_deref(), Some(expected_tags.as_str()));
}

#[test]
fn delete_bucket_waits_for_bucket_write_handle_action() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-waits-handle";
    let coord = Arc::new(setup_coordinator_with_pg_count(tmp.path(), 1));
    let requester = test_requester();

    coord
        .create_bucket(&CreateBucketRequest {
            name: trusted_bucket_name(bucket),
            requester: requester.clone(),
            acl: CreateBucketAcl::DefaultPrivate,
            namespace: BucketNamespace::Global,
            ownership: BucketObjectOwnership::BucketOwnerEnforced,
            object_lock_enabled: false,
        })
        .unwrap();

    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (drain_wait_tx, drain_wait_rx) = mpsc::channel();
    let (delete_tx, delete_rx) = mpsc::channel();
    let _hook_guard = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(trusted_bucket_name(bucket)),
        before_bucket_write_drain_wait: Some(Arc::new(move || {
            let _ = drain_wait_tx.send(());
        })),
        ..BucketScopedTestHooks::default()
    });

    let write_coord = Arc::clone(&coord);
    let write_request = object_request(bucket, "key", requester.clone());
    let write_thread = thread::spawn(move || {
        write_coord.with_bucket_write_handle_for(
            &write_request,
            BucketHandleRequest::new(),
            |_bucket| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok::<_, ServerError>(())
            },
        )
    });

    started_rx.recv().unwrap();

    let delete_coord = Arc::clone(&coord);
    let delete_request = BucketRequest {
        name: trusted_bucket_name(bucket),
        requester: requester.clone(),
        expected_bucket_owner: None,
    };
    let delete_thread = thread::spawn(move || {
        let result = delete_coord.delete_bucket(&delete_request);
        delete_tx.send(result).unwrap();
    });

    drain_wait_rx.recv().unwrap();
    assert!(matches!(
        delete_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));

    release_tx.send(()).unwrap();

    write_thread.join().unwrap().unwrap();
    delete_thread.join().unwrap();
    delete_rx.recv().unwrap().unwrap();
}

#[test]
fn tagging_rejects_replacement_bucket_after_authorization() {
    for action in [
        "put-bucket",
        "delete-bucket",
        "get-object",
        "get-object-missing",
        "get-object-version-missing",
        "put-object",
        "delete-object",
    ] {
        let tmp = test_util::tempdir();
        let bucket = "tagging-incarnation-bucket";
        let coord = Arc::new(setup_coordinator_with_pg_count(tmp.path(), 1));
        coord
            .create_bucket_for_owner("default-owner", bucket, false)
            .unwrap();

        let _write_serial = BUCKET_WRITE_HANDLE_TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let (authorized_tx, authorized_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (deleted_tx, deleted_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let gate_entered = AtomicBool::new(false);
        let gate = Arc::new(move || {
            if !gate_entered.swap(true, Ordering::SeqCst) {
                authorized_tx.send(()).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
            }
        });
        let is_object = action.contains("object");
        let _write_hooks =
            coord.install_bucket_write_handle_test_hooks(BucketWriteHandleTestHooks {
                bucket: Some(bucket.to_string()),
                after_object_metadata_policy_context: is_object
                    .then(|| Arc::clone(&gate) as Arc<dyn Fn() + Send + Sync>),
                after_bucket_tagging_authorization: (!is_object)
                    .then(|| Arc::clone(&gate) as Arc<dyn Fn() + Send + Sync>),
                ..BucketWriteHandleTestHooks::default()
            });
        let action_coord = Arc::clone(&coord);
        let action_thread = thread::spawn(move || match action {
            "put-bucket" => action_coord.put_bucket_tags(&PutBucketTagsRequest {
                bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
                tags: bucket_tag_set(
                    "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>",
                ),
            }),
            "delete-bucket" => action_coord.delete_bucket_tags(
                &bucket_request_with_expected_owner(bucket, test_requester(), None),
            ),
            "get-object" | "get-object-missing" | "get-object-version-missing" => action_coord
                .get_object_tags(&object_version_request_with_expected_owner(
                    bucket,
                    "key",
                    (action == "get-object-version-missing").then(|| VersionId::from_u64(7)),
                    test_requester(),
                    None,
                ))
                .map(|_| ()),
            "put-object" => put_object_tags_test(
                &action_coord,
                bucket,
                "key",
                None,
                "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>",
                test_requester(),
                None,
            ),
            "delete-object" => {
                action_coord.delete_object_tags(&object_version_request_with_expected_owner(
                    bucket,
                    "key",
                    None,
                    test_requester(),
                    None,
                ))
            }
            _ => unreachable!(),
        });

        authorized_rx
            .recv_timeout(TEST_EVENT_TIMEOUT)
            .expect("tagging reached the authorization boundary");
        let delete_coord = Arc::clone(&coord);
        let delete_thread = thread::spawn(move || {
            deleted_tx
                .send(delete_bucket_test(&delete_coord, bucket))
                .unwrap();
        });
        let deletion = deleted_rx.recv_timeout(Duration::from_secs(5));
        if deletion.is_err() {
            release_tx.send(()).unwrap();
            let _ = action_thread.join().unwrap();
            delete_thread.join().unwrap();
            panic!("{action}: bucket deletion waited for the tagging operation");
        }
        deletion.unwrap().unwrap();
        delete_thread.join().unwrap();
        let mut recreated = false;
        for _ in 0..100 {
            if coord
                .create_bucket_for_owner("default-owner", bucket, false)
                .is_ok()
            {
                recreated = true;
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert!(recreated, "{action}: replacement bucket was not created");
        let replacement_tags = bucket_tag_set(
            "<Tagging><TagSet><Tag><Key>source</Key><Value>replacement</Value></Tag></TagSet></Tagging>",
        );
        if is_object {
            if action != "get-object-missing" {
                let replacement_object_tags = object_tag_set(
                "<Tagging><TagSet><Tag><Key>source</Key><Value>replacement</Value></Tag></TagSet></Tagging>",
            );
                test_helpers::put_object(
                    &coord,
                    &PutObjectRequest {
                        encryption: WriteEncryptionRequest::none(),
                        policy_context: PutObjectPolicyContext::default(),
                        object_lock: ObjectLockState::default(),
                        object: object_request_with_expected_owner(
                            bucket,
                            "key",
                            test_requester(),
                            None,
                        ),
                        data: b"replacement",
                        metadata: &MetadataBlob::new(),
                        system_metadata: &SystemMetadata::EMPTY,
                        tags: Some(&replacement_object_tags),
                        cond: NO_WRITE,
                        acl: NO_PUT_OBJECT_ACL.into(),
                    },
                )
                .unwrap();
            }
        } else {
            coord
                .put_bucket_tags(&PutBucketTagsRequest {
                    bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
                    tags: replacement_tags.clone(),
                })
                .unwrap();
        }
        release_tx.send(()).unwrap();
        let result = action_thread.join().unwrap();
        assert!(result.is_err(), "{action}: stale authorization succeeded");
        if action.starts_with("get-object") {
            assert!(
                matches!(
                    &result,
                    Err(ServerError::ObjectRead(failure))
                        if failure.diagnostic_cause_label() == "stale_object_read_subject"
                ),
                "{action}: expected stale incarnation, got {result:?}"
            );
        }
        if is_object {
            if action != "get-object-missing" {
                let tags =
                    get_object_tags_test(&coord, bucket, "key", None, test_requester(), None)
                        .unwrap()
                        .unwrap();
                assert!(
                    tags.contains("<Value>replacement</Value>"),
                    "{action}: {tags}"
                );
            }
        } else {
            assert_eq!(
                coord
                    .get_bucket_tags(&bucket_request_with_expected_owner(
                        bucket,
                        test_requester(),
                        None,
                    ))
                    .unwrap(),
                Some(replacement_tags),
                "{action}: replacement bucket tags changed"
            );
        }
    }
}

#[test]
fn bucket_tagging_mutations_reuse_the_command_incarnation_read() {
    let tmp = test_util::tempdir();
    let bucket = "tagging-incarnation-read-count";
    let coord = setup_coordinator_with_pg_count(tmp.path(), 1);
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let read_count = Arc::clone(&reads);
    let _hook = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(trusted_bucket_name(bucket)),
        before_bucket_metadata_read: Some(Arc::new(move || {
            read_count.fetch_add(1, Ordering::SeqCst);
        })),
        ..BucketScopedTestHooks::default()
    });
    coord
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(bucket, test_requester(), None),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>a</Key><Value>b</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap();
    assert!(
        (1..=2).contains(&reads.load(Ordering::SeqCst)),
        "PUT repeated bucket reads"
    );
    reads.store(0, Ordering::SeqCst);
    coord
        .delete_bucket_tags(&bucket_request_with_expected_owner(
            bucket,
            test_requester(),
            None,
        ))
        .unwrap();
    assert!(
        (1..=2).contains(&reads.load(Ordering::SeqCst)),
        "DELETE repeated bucket reads"
    );
}

#[test]
fn http_cors_lookup_hides_deleting_bucket_before_finalization() {
    let tmp = test_util::tempdir();
    let storage = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage),
    );
    let name = "cors-delete";
    coord
        .create_bucket_for_owner("default-owner", name, false)
        .unwrap();
    let cors = "<CORSConfiguration><CORSRule><AllowedMethod>PUT</AllowedMethod><AllowedOrigin>https://example.com</AllowedOrigin></CORSRule></CORSConfiguration>";
    coord
        .put_bucket_cors(&put_bucket_config_request_with_expected_owner(
            name,
            cors,
            test_requester(),
            None,
        ))
        .unwrap();
    let bucket = trusted_bucket_name(name);
    let admission = coord.admit_storage_route_for_request().unwrap();
    assert_eq!(
        coord
            .load_bucket_cors_config(&admission, &bucket)
            .unwrap()
            .as_deref(),
        Some(cors)
    );
    storage.test_begin_current_bucket_delete(&bucket).unwrap();
    assert!(matches!(
        coord.load_bucket_cors_config(&admission, &bucket),
        Err(ServerError::BucketNotFound { .. })
    ));
}

#[test]
fn delete_bucket_authorizes_idempotent_retry_while_deleting() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-idempotent-auth";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    storage_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap();

    delete_bucket_test(&coord, bucket)
        .expect("idempotent DeleteBucket retry should authorize while bucket delete drain exists");
}

#[test]
fn delete_bucket_authorization_adopts_active_preserved_attempt_without_drain_wait() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-active-attempt-auth";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0, 1, 2]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    storage_cluster
        .test_seed_bucket_delete_attempt(
            &bucket_name,
            storage::test_support::TestBucketDeleteAttemptOutcomeKind::Retryable,
            storage::test_support::TestBucketDeleteAttemptPhase::ReservationWait,
            "seeded reservation-wait attempt for auth adoption".to_string(),
        )
        .unwrap();

    let _serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(bucket_name.clone()),
        before_bucket_write_drain_wait: Some(Arc::new(|| {
            panic!("DeleteBucket authorization should not wait behind its own preserved attempt");
        })),
        ..BucketScopedTestHooks::default()
    });

    delete_bucket_test(&coord, bucket)
        .expect("DeleteBucket should authorize and adopt the preserved active attempt");

    assert!(matches!(
        storage_cluster.test_bucket_presence(&bucket_name).unwrap(),
        storage::test_support::TestBucketPresence::Deleting
            | storage::test_support::TestBucketPresence::Missing
    ));
}

#[test]
fn delete_bucket_expired_route_map_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-expired-route-map";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let expired_cluster = process_local_cluster_with_route_map_validity(
        &storage_cluster,
        RouteMapValidity::until_ms(1).unwrap(),
    );
    let expired_coord = setup_direct_coordinator_with_storage_cluster(expired_cluster);
    let err = delete_bucket_test(&expired_coord, bucket).unwrap_err();
    assert_pressure_evidence(&err, "store_topology_failure");
}

#[test]
fn delete_bucket_stale_metadata_route_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-stale-route";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    let stale_cluster = same_epoch_cluster_with_stale_current_pg_routes(&storage_cluster);
    let storage_err = stale_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap_err();
    assert!(
        matches!(
            storage_err.kind(),
            storage::BucketWriteDrainFailureKind::SlowDown
        ),
        "fixture should exercise StaleMetadataRoute, got {storage_err:?}"
    );

    let stale_coord = setup_direct_coordinator_with_storage_cluster(stale_cluster);
    let err = delete_bucket_test(&stale_coord, bucket).unwrap_err();
    assert_pressure_evidence(&err, "store_topology_failure");
}

#[test]
fn delete_bucket_route_map_expiry_after_drain_maps_to_slow_down() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-mid-expired-route-map";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();

    let valid_until = storage::clock::wall_time_millis().saturating_add(250);
    let expiring_cluster = process_local_cluster_with_route_map_validity(
        &storage_cluster,
        RouteMapValidity::until_ms(valid_until).unwrap(),
    );
    let expiring_coord =
        setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
            expiring_cluster,
        );

    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _hook_guard = install_bucket_scoped_test_hooks(BucketScopedTestHooks {
        target: Some(trusted_bucket_name(bucket)),
        after_begin_bucket_delete_drain: Some(Arc::new(move || {
            while storage::clock::wall_time_millis() <= valid_until {
                thread::sleep(Duration::from_millis(5));
            }
        })),
        ..BucketScopedTestHooks::default()
    });

    let err = delete_bucket_test(&expiring_coord, bucket).unwrap_err();
    assert!(matches!(err, ServerError::SlowDown), "{err:?}");

    let info = storage_cluster
        .head_bucket_info(&trusted_bucket_name(bucket))
        .unwrap();
    assert_eq!(info.state, storage::BucketState::Active);
}

#[test]
fn delete_bucket_stale_raw_authorization_does_not_delete_recreated_bucket() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-stale-auth-recreate";
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    // This test must retain the deleting incarnation until it has captured the
    // idempotent-retry authorization. A background finalizer can otherwise
    // delete it between the explicit begin call and authorization.
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    coord
        .create_bucket_for_owner("attacker-owner", bucket, false)
        .unwrap();

    let bucket_name = trusted_bucket_name(bucket);
    storage_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap();
    let stale_authorized = coord
        .authorize_delete_bucket(&bucket_request_with_expected_owner(
            bucket,
            test_helpers::requester("attacker-owner"),
            None,
        ))
        .expect("idempotent retry should authorize against the deleting bucket incarnation");

    finalize_deleting_bucket_metadata_for_test(&storage_cluster, &bucket_name);
    coord
        .create_bucket_for_owner("victim-owner", bucket, false)
        .unwrap();
    let recreated = storage_cluster.head_bucket_info(&bucket_name).unwrap();
    assert_eq!(recreated.owner_principal, "victim-owner");
    assert_eq!(recreated.state, storage::BucketState::Active);
    assert_ne!(
        recreated.bucket_incarnation_generation, stale_authorized.bucket_incarnation_generation,
        "recreated bucket must be a distinct incarnation"
    );

    let route_handle = test_storage_route_handle(Arc::clone(&storage_cluster));
    let admission = route_handle.admit_current_route().unwrap();
    let route = admission
        .active_bucket_route(&stale_authorized.name)
        .unwrap();
    let err = route
        .begin_bucket_delete_if_current(storage::BucketIdentityGenerations {
            bucket_execution_generation: stale_authorized.bucket_execution_generation,
            bucket_incarnation_generation: stale_authorized.bucket_incarnation_generation,
        })
        .unwrap_err();
    assert!(
        matches!(
            err.kind(),
            storage::BucketWriteDrainFailureKind::OperationAborted
        ),
        "stale authorization should return retryable contention, got {err:?}"
    );

    let still_active = storage_cluster.head_bucket_info(&bucket_name).unwrap();
    assert_eq!(still_active.owner_principal, "victim-owner");
    assert_eq!(still_active.state, storage::BucketState::Active);
    assert_eq!(
        still_active.bucket_incarnation_generation,
        recreated.bucket_incarnation_generation
    );
}

#[test]
fn head_object_lazily_populates_bucket_fast_path_for_boe_bucket() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count(tmp.path(), METADATA_FANOUT_TEST_PG_COUNT);
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        "bucket",
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_requester(),
        None,
    )
    .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&coord, "bucket", "head-fast");
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    coord.remove_bucket_fast_path(&trusted_bucket_name("bucket"));
    assert!(coord
        .get_bucket_fast_path(&trusted_bucket_name("bucket"))
        .is_none());

    let head = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(head.size, 4);

    let cached = coord
        .get_bucket_fast_path(&trusted_bucket_name("bucket"))
        .expect("head_object should populate BOE bucket fast path");
    assert_eq!(cached.name.as_str(), "bucket");
    assert_eq!(cached.state, BucketState::Active);
}

#[test]
fn head_object_waits_for_bucket_metadata_when_non_boe_bucket_fast_path_is_warm() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-head-fast-no-pg";
    let pg_ids: Vec<u32> = (0..METADATA_FANOUT_TEST_PG_COUNT).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "head-fast");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            panic!("non-BOE head_object should not use fast bucket path");
        })),
    });
    let bucket_metadata = storage_cluster
        .test_hold_bucket_metadata(&trusted_bucket_name(bucket))
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let res = reader.head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        });
        tx.send(res).unwrap();
    });

    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(
        rx.try_recv().is_err(),
        "head_object returned before bucket metadata hold was released"
    );
    drop(bucket_metadata);
    let head = rx
        .recv()
        .expect("head_object should complete after bucket metadata hold is released")
        .unwrap();
    assert_eq!(head.size, 4);
    handle.join().unwrap();
}

#[test]
fn head_object_uses_validated_boe_fast_path_when_warm() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-head-boe-fast-no-pg";
    let pg_ids: Vec<u32> = (0..METADATA_FANOUT_TEST_PG_COUNT).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_requester(),
        None,
    )
    .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "head-boe-fast");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let event_tx_load = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx_load.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
    });
    let head = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert_eq!(head.size, 4);
}

#[test]
fn head_object_uses_validated_boe_policy_and_abac_tags_fast_path_when_warm() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-head-policy-abac-fast";
    let pg_ids: Vec<u32> = (0..METADATA_FANOUT_TEST_PG_COUNT).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    admin
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(
                bucket,
                test_helpers::requester("111122223333"),
                None,
            ),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap();
    admin
        .put_bucket_abac(&PutBucketAbacRequest {
            bucket: bucket_request_with_expected_owner(
                bucket,
                test_helpers::requester("111122223333"),
                None,
            ),
            enabled: true,
        })
        .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-head-policy-abac-fast/*","Condition":{"StringEquals":{"s3:BucketTag/security":"public"}}}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();

    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "head-policy-abac-fast");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                &key,
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let cached = reader
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .expect("head_object should populate policy/tag fast path");
    assert!(matches!(
        cached.policy,
        storage::BucketFastPathPolicy::Loaded(_)
    ));
    assert!(matches!(
        cached.tags,
        storage::BucketFastPathTags::Loaded(_)
    ));

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let event_tx_load = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx_load.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
    });
    let head = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert_eq!(head.size, 4);

    admin
        .put_bucket_tags_for_tag_resource(&PutBucketTagControlRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner(
                    bucket,
                    test_helpers::requester("111122223333"),
                    None,
                ),
            },
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>private</Value></Tag></TagSet></Tagging>",
            ),
            request_tags: &[],
        })
        .unwrap();
    assert!(admin
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .is_some());
}

#[test]
fn head_object_fast_path_denies_with_non_matching_boe_abac_bucket_tags() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-head-policy-abac-fast-deny";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    admin
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(
                bucket,
                test_helpers::requester("111122223333"),
                None,
            ),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>private</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap();
    admin
        .put_bucket_abac(&PutBucketAbacRequest {
            bucket: bucket_request_with_expected_owner(
                bucket,
                test_helpers::requester("111122223333"),
                None,
            ),
            enabled: true,
        })
        .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-head-policy-abac-fast-deny/*","Condition":{"StringEquals":{"s3:BucketTag/security":"public"}}}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();

    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "head-policy-abac-fast-deny");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                &key,
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("111122223333"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let cached = reader
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .expect("head_object should populate policy/tag fast path");
    assert!(matches!(
        cached.policy,
        storage::BucketFastPathPolicy::Loaded(_)
    ));
    assert!(matches!(
        cached.tags,
        storage::BucketFastPathTags::Loaded(_)
    ));

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let event_tx_load = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx_load.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
    });
    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(err, ServerError::AccessDenied));
}

#[test]
fn head_object_reloads_after_boe_policy_mutation_rebuilds_fast_path() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-head-policy-cold-fallback";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader_after_reload =
        setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_requester(),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-head-policy-cold-fallback/*"}]}"#,
        test_requester(),
        None,
    )
    .unwrap();

    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "head-policy-cold");
    let key_after_reload = key.clone();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert!(reader
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .is_some());

    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-head-policy-cold-fallback/*"}]}"#,
        test_requester(),
        None,
    )
    .unwrap();
    let cached = reader
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .expect("policy mutation should leave cached entry in place");
    assert!(
        storage_cluster
            .test_bucket_execution_generation_is_newer_than(
                &trusted_bucket_name(bucket),
                cached.bucket_execution_generation,
            )
            .expect("policy mutation should leave bucket metadata readable"),
        "bucket execution generation should advance on policy mutation"
    );
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&trusted_bucket_name(bucket)),
        Some(false),
        "same-process policy mutation should immediately mark the cached BOE entry stale"
    );

    {
        let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let saw_storage_load = Arc::new(AtomicBool::new(false));
        let saw_fast_path = Arc::new(AtomicBool::new(false));
        let saw_storage_load_hook = Arc::clone(&saw_storage_load);
        let saw_fast_path_hook = Arc::clone(&saw_fast_path);
        let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
            bucket: Some(bucket.to_string()),
            before_storage_load: Some(Arc::new(move || {
                saw_storage_load_hook.store(true, Ordering::SeqCst);
            })),
            after_policy_fast_path_hit: Some(Arc::new(move || {
                saw_fast_path_hook.store(true, Ordering::SeqCst);
            })),
        });
        let (tx, rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            let res = reader.head_object(&GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    bucket,
                    &key,
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            });
            tx.send(res).unwrap();
        });
        let head = rx
            .recv_timeout(TEST_EVENT_TIMEOUT)
            .expect("head_object should complete after storage reload")
            .unwrap();
        assert!(
            saw_storage_load.load(Ordering::SeqCst),
            "first read after policy mutation should reload from storage"
        );
        assert_eq!(head.size, 4);
        handle.join().unwrap();
    }

    {
        let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
            .get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap();
        let saw_storage_load = Arc::new(AtomicBool::new(false));
        let saw_fast_path = Arc::new(AtomicBool::new(false));
        let saw_storage_load_hook = Arc::clone(&saw_storage_load);
        let saw_fast_path_hook = Arc::clone(&saw_fast_path);
        let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
            bucket: Some(bucket.to_string()),
            before_storage_load: Some(Arc::new(move || {
                saw_storage_load_hook.store(true, Ordering::SeqCst);
            })),
            after_policy_fast_path_hit: Some(Arc::new(move || {
                saw_fast_path_hook.store(true, Ordering::SeqCst);
            })),
        });
        let (tx, rx) = mpsc::channel();
        let handle = thread::spawn(move || {
            let res = reader_after_reload.head_object(&GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    bucket,
                    &key_after_reload,
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            });
            tx.send(res).unwrap();
        });
        let head = rx
            .recv_timeout(TEST_EVENT_TIMEOUT)
            .expect("head_object should complete from rebuilt fast path")
            .unwrap();
        assert!(
            !saw_storage_load.load(Ordering::SeqCst),
            "rebuilt BOE entry should not reload from storage on the next read"
        );
        assert!(
            saw_fast_path.load(Ordering::SeqCst),
            "rebuilt BOE entry should serve the next read from the fast path"
        );
        assert_eq!(head.size, 4);
        handle.join().unwrap();
    }
}

#[test]
fn production_storage_cluster_constructors_share_bucket_fast_path_cache_across_coordinators() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-prod-shared-cache";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-prod-shared-cache/*"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert!(matches!(
        reader
            .get_bucket_fast_path(&trusted_bucket_name(bucket))
            .expect("reader should warm shared fast path")
            .policy,
        storage::BucketFastPathPolicy::Loaded(_)
    ));

    admin
        .delete_bucket_policy(&bucket_request_with_expected_owner(
            bucket,
            test_helpers::requester("111122223333"),
            None,
        ))
        .unwrap();

    assert!(reader
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .is_some());

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });
    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(err, ServerError::AccessDenied));
}

#[test]
fn head_object_validates_independent_fast_path_before_stale_policy_allow() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-tighten";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let writer =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-tighten/*"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    writer
        .delete_bucket_policy(&bucket_request_with_expected_owner(
            bucket,
            test_helpers::requester("111122223333"),
            None,
        ))
        .unwrap();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "writer-side cache hints must not touch an independent reader cache"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::AccessDenied));
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn head_object_validates_independent_fast_path_before_stale_policy_deny() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-loosen";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let writer =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::AccessDenied));
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    put_bucket_policy_test(
        &writer,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-loosen/*"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "writer-side cache hints must not touch an independent reader cache"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn head_object_validates_independent_fast_path_before_stale_abac_tags() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-tags";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let writer =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let owner_account = "111122223333";
    let owner_requester = test_helpers::requester(owner_account);

    admin
        .create_bucket_for_owner(owner_account, bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();
    admin
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(bucket, owner_requester.clone(), None),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap();
    admin
        .put_bucket_abac(&PutBucketAbacRequest {
            bucket: bucket_request_with_expected_owner(bucket, owner_requester.clone(), None),
            enabled: true,
        })
        .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-tags/*","Condition":{"StringEquals":{"s3:BucketTag/security":"public"}}}]}"#,
        owner_requester.clone(),
        None,
    )
    .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "cross-process-tags");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, owner_requester.clone(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );
    let cached = reader
        .get_bucket_fast_path(&bucket_name)
        .expect("reader should warm shared fast path");
    assert!(matches!(
        cached.policy,
        storage::BucketFastPathPolicy::Loaded(_)
    ));
    assert!(matches!(
        cached.tags,
        storage::BucketFastPathTags::Loaded(_)
    ));

    writer
        .put_bucket_tags_for_tag_resource(&PutBucketTagControlRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner(bucket, owner_requester, None),
            },
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>private</Value></Tag></TagSet></Tagging>",
            ),
            request_tags: &[],
        })
        .unwrap();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "writer-side cache hints must not touch an independent reader cache"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::AccessDenied));
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn get_object_validates_independent_fast_path_before_stale_ownership_controls() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-ownership";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let writer =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let owner_canonical_id = CanonicalUserId::from_principal("owner-a");

    create_bucket_for_owner_with_flags(
        &admin,
        "owner-a",
        &owner_canonical_id,
        bucket,
        false,
        false,
        false,
    )
    .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"writer-a"},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-ownership/*"}]}"#,
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("writer-a"),
                None,
            ),
            data: b"writer-owned",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"owner-a"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-ownership/*"}]}"#,
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("owner-a"),
        None,
    )
    .unwrap();

    let warm = reader
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("owner-a"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(warm.body.read_all().unwrap(), b"writer-owned");
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    writer
        .delete_bucket_ownership_controls(&bucket_request_with_expected_owner(
            bucket,
            test_helpers::requester("owner-a"),
            None,
        ))
        .unwrap();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "writer-side cache hints must not touch an independent reader cache"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let err = reader
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("owner-a"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::AccessDenied));
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn get_object_validates_independent_fast_path_before_stale_public_access_block() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-pab";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let writer =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let owner_requester = test_helpers::requester("111122223333");

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                owner_requester.clone(),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-pab/*"},{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-pab/*"}]}"#,
        owner_requester.clone(),
        None,
    )
    .unwrap();

    reader
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    put_bucket_public_access_block_test(
        &writer,
        bucket,
        "<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
        owner_requester,
        None,
    )
    .unwrap();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "writer-side cache hints must not touch an independent reader cache"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let err = reader
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::AccessDenied));
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn head_object_reloads_snapshot_when_fast_path_identity_validation_fails() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-identity-load-failure";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let coord = setup_process_isolated_cache_coordinator_with_storage_cluster(storage_cluster);
    let owner_requester = test_helpers::requester("111122223333");

    coord
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &coord,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-identity-load-failure/*"}]}"#,
        owner_requester.clone(),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "key", owner_requester, None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let _identity_load_error_guard =
        install_bucket_fast_path_identity_load_error_test_hook(bucket.to_string());
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let head = coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(head.size, 4);
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(
        event_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "the authoritative snapshot reload should replace the rejected fast-path entry"
    );
}

#[test]
fn parsed_policy_cache_bypasses_fast_path_when_identity_validation_fails() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-parsed-policy-identity-load-failure";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let coord = setup_process_isolated_cache_coordinator_with_storage_cluster(storage_cluster);
    let owner_requester = test_helpers::requester("111122223333");

    coord
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &coord,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-parsed-policy-identity-load-failure/*"}]}"#,
        owner_requester.clone(),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, "key", owner_requester, None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    let bucket_summary = coord.unchecked_active_bucket_summary(bucket).unwrap();
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );
    assert!(
        coord
            .get_bucket_fast_path(&bucket_name)
            .expect("head_object should populate BOE fast-path policy")
            .bucket_policy_present
    );

    let _identity_load_error_guard =
        install_bucket_fast_path_identity_load_error_test_hook(bucket.to_string());
    let parsed_policy = coord.cached_bucket_policy(&bucket_summary).unwrap();

    assert!(
        parsed_policy.is_some(),
        "loaded bucket policy fallback should still parse after the cached policy proof fails"
    );
    assert_eq!(
        coord.bucket_fast_path_is_fresh_for_test(&bucket_name),
        None,
        "failed parsed-policy identity validation should remove the cached fast-path entry"
    );
}

#[test]
fn head_object_rejects_old_incarnation_fast_path_after_delete_recreate() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-cross-process-recreate";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader =
        setup_process_isolated_cache_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-recreate/*"},{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket-fast-path-cross-process-recreate"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();

    let warm_err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(
        matches!(warm_err, ServerError::ObjectNotFound { .. }),
        "unexpected warm error: {warm_err:?}"
    );
    let bucket_name = trusted_bucket_name(bucket);
    let cached_identity = reader
        .get_bucket_fast_path(&bucket_name)
        .expect("BOE read should warm cache")
        .identity();
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    storage_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap();
    finalize_deleting_bucket_metadata_for_test(&storage_cluster, &bucket_name);
    let recreated_owner = CanonicalUserId::from_principal("777788889999");
    storage_cluster
        .create_bucket_with_config_and_load_info(&storage::CreateBucketConfig {
            name: bucket,
            owner_principal: "777788889999",
            owner_canonical_id: &recreated_owner,
            acl_grants: &AclGrants::default(),
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: storage::BucketOwnershipControls {
                object_ownership: storage::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();
    let recreated = storage_cluster
        .load_bucket_fast_path_identity(&bucket_name)
        .unwrap()
        .expect("recreated bucket should have a fast-path identity");
    assert_ne!(
        recreated.bucket_incarnation_generation, cached_identity.bucket_incarnation_generation,
        "delete/recreate must change the bucket incarnation used by cache validation"
    );
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "isolated reader cache should not receive writer-side invalidation"
    );

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });

    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(
        event_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert!(matches!(err, ServerError::AccessDenied));
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        None,
        "old-incarnation cache entry should be removed after request-time validation"
    );
}

#[test]
fn bucket_fast_path_watcher_survives_first_cluster_handle_drop() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-watch-first-handle-drop";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-watch-first-handle-drop/*"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    drop(admin);
    storage_cluster
        .delete_bucket_subresource_and_load_info(
            &bucket_name,
            storage::OpaqueBucketSubresourceKind::Policy,
        )
        .unwrap();

    let start = std::time::Instant::now();
    while reader.bucket_fast_path_is_fresh_for_test(&bucket_name) != Some(false) {
        assert!(
            start.elapsed() < BUCKET_FAST_PATH_WATCH_TEST_TIMEOUT,
            "bucket fast path watcher stopped after first cluster handle was dropped"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }
}

#[test]
fn bucket_fast_path_watcher_observes_direct_storage_policy_mutation() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-watch-direct-policy";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::444455556666:root"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket-fast-path-watch-direct-policy/*"}]}"#,
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket,
                "key",
                test_helpers::requester("111122223333"),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let bucket_name = trusted_bucket_name(bucket);
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    storage_cluster
        .delete_bucket_subresource_and_load_info(
            &bucket_name,
            storage::OpaqueBucketSubresourceKind::Policy,
        )
        .unwrap();

    let start = std::time::Instant::now();
    while reader.bucket_fast_path_is_fresh_for_test(&bucket_name) != Some(false) {
        assert!(
            start.elapsed() < BUCKET_FAST_PATH_WATCH_TEST_TIMEOUT,
            "bucket fast path watcher did not observe direct storage policy mutation"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });
    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "key",
                None,
                test_helpers::requester("444455556666"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(err, ServerError::AccessDenied));
}

#[test]
fn bucket_fast_path_watcher_observes_direct_storage_delete_recreate() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-watch-direct-recreate";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();
    let warm_err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("111122223333"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(
        matches!(warm_err, ServerError::ObjectNotFound { .. }),
        "unexpected warm error: {warm_err:?}"
    );
    let bucket_name = trusted_bucket_name(bucket);
    let cached_generation = reader
        .get_bucket_fast_path(&bucket_name)
        .expect("BOE read should warm cache")
        .bucket_execution_generation;
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true)
    );

    storage_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap();
    finalize_deleting_bucket_metadata_for_test(&storage_cluster, &bucket_name);
    let recreated_owner = CanonicalUserId::from_principal("777788889999");
    storage_cluster
        .create_bucket_with_config_and_load_info(&storage::CreateBucketConfig {
            name: bucket,
            owner_principal: "777788889999",
            owner_canonical_id: &recreated_owner,
            acl_grants: &AclGrants::default(),
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: storage::BucketOwnershipControls {
                object_ownership: storage::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();
    assert!(
        storage_cluster
            .test_bucket_execution_generation_is_newer_than(&bucket_name, cached_generation)
            .unwrap(),
        "delete/recreate must advance authoritative bucket execution generation"
    );

    let start = std::time::Instant::now();
    while reader.bucket_fast_path_is_fresh_for_test(&bucket_name) == Some(true) {
        assert!(
            start.elapsed() < BUCKET_FAST_PATH_WATCH_TEST_TIMEOUT,
            "bucket fast path watcher did not invalidate after direct storage delete/recreate"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });
    let err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("111122223333"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(matches!(err, ServerError::AccessDenied));
}

#[test]
fn bucket_fast_path_watcher_recovers_after_observing_missing_bucket_before_recreate() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-fast-path-watch-delete-then-recreate";
    let pg_ids: Vec<u32> = (0..4).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let reader = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("111122223333", bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &admin,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        test_helpers::requester("111122223333"),
        None,
    )
    .unwrap();

    let warm_err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("111122223333"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(
        matches!(warm_err, ServerError::ObjectNotFound { .. }),
        "unexpected warm error: {warm_err:?}"
    );
    let bucket_name = trusted_bucket_name(bucket);
    assert!(
        reader.get_bucket_fast_path(&bucket_name).is_some(),
        "BOE read should warm cache"
    );

    storage_cluster
        .test_begin_current_bucket_delete(&bucket_name)
        .unwrap();
    finalize_deleting_bucket_metadata_for_test(&storage_cluster, &bucket_name);

    let start = std::time::Instant::now();
    while reader.get_bucket_fast_path(&bucket_name).is_some() {
        assert!(
            start.elapsed() < BUCKET_FAST_PATH_WATCH_TEST_TIMEOUT,
            "bucket fast path watcher did not remove cache entry after direct delete"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }

    let recreated_owner = CanonicalUserId::from_principal("111122223333");
    storage_cluster
        .create_bucket_with_config_and_load_info(&storage::CreateBucketConfig {
            name: bucket,
            owner_principal: "111122223333",
            owner_canonical_id: &recreated_owner,
            acl_grants: &AclGrants::default(),
            public_read: false,
            public_write: false,
            versioning: BucketVersioningState::Disabled,
            object_lock: BucketObjectLockConfig::default(),
            ownership_controls: storage::BucketOwnershipControls {
                object_ownership: storage::BucketObjectOwnership::ObjectWriter,
            },
        })
        .unwrap();
    storage_cluster
        .put_bucket_ownership_controls_and_load_info(
            &bucket_name,
            BucketOwnershipControls {
                object_ownership: BucketObjectOwnership::BucketOwnerEnforced,
            },
        )
        .unwrap();

    let reload_err = reader
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                "missing-key",
                None,
                test_helpers::requester("111122223333"),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(
        matches!(reload_err, ServerError::ObjectNotFound { .. }),
        "unexpected reload error: {reload_err:?}"
    );
    assert_eq!(
        reader.bucket_fast_path_is_fresh_for_test(&bucket_name),
        Some(true),
        "recreated bucket should repopulate a fresh BOE fast-path entry"
    );
}

#[test]
fn put_bucket_tags_invalidates_warm_fast_path_tags() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-put-tags-invalidates-fast-path";
    let coord = setup_coordinator_with_pg_count(tmp.path(), METADATA_FANOUT_TEST_PG_COUNT);
    let owner_account = "111122223333";
    let owner_requester = test_helpers::requester(owner_account);

    coord
        .create_bucket_for_owner(owner_account, bucket, false)
        .unwrap();
    put_bucket_ownership_controls_test(
        &coord,
        bucket,
        "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>",
        owner_requester.clone(),
        None,
    )
    .unwrap();
    coord
        .put_bucket_tags(&PutBucketTagsRequest {
            bucket: bucket_request_with_expected_owner(bucket, owner_requester.clone(), None),
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>public</Value></Tag></TagSet></Tagging>",
            ),
        })
        .unwrap();
    coord
        .put_bucket_abac(&PutBucketAbacRequest {
            bucket: bucket_request_with_expected_owner(bucket, owner_requester.clone(), None),
            enabled: true,
        })
        .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&coord, bucket, "put-tags-invalidates");
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, owner_requester.clone(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                owner_requester.clone(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let cached = coord
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .expect("bucket fast path should be populated");
    assert!(matches!(
        cached.tags,
        storage::BucketFastPathTags::Loaded(_)
    ));

    coord
        .put_bucket_tags_for_tag_resource(&PutBucketTagControlRequest {
            control: BucketTagControlRequest {
                bucket: bucket_request_with_expected_owner(bucket, owner_requester, None),
            },
            tags: bucket_tag_set(
                "<Tagging><TagSet><Tag><Key>security</Key><Value>private</Value></Tag></TagSet></Tagging>",
            ),
            request_tags: &[],
        })
        .unwrap();

    assert!(coord
        .get_bucket_fast_path(&trusted_bucket_name(bucket))
        .is_some());

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel::<LockWaitEvent>();
    let event_tx_fast_path = event_tx.clone();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            let _ = event_tx_fast_path.send(LockWaitEvent::UnexpectedStorageLoad);
        })),
    });
    coord
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_helpers::requester(owner_account),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
}

#[test]
fn delete_object_falls_back_to_storage_load_when_bucket_fast_path_is_acl_free() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-delete-fast-no-pg";
    let pg_ids: Vec<u32> = (0..METADATA_FANOUT_TEST_PG_COUNT).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    let deleter = setup_same_process_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));

    admin
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    let key = find_key_with_object_pg_ne_bucket_pg(&admin, bucket, "delete-fast");
    test_helpers::put_object(
        &admin,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(bucket, &key, test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    deleter.remove_bucket_fast_path(&trusted_bucket_name(bucket));
    admin
        .head_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();

    let _serial = BUCKET_POLICY_LOAD_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let _hook_guard = install_bucket_policy_load_test_hooks(BucketPolicyLoadTestHooks {
        bucket: Some(bucket.to_string()),
        before_storage_load: Some(Arc::new(move || {
            let _ = event_tx.send(LockWaitEvent::Progress);
        })),
        after_policy_fast_path_hit: Some(Arc::new(move || {
            panic!("delete_object should not use ACL-free fast bucket path");
        })),
    });
    let bucket_metadata = storage_cluster
        .test_hold_bucket_metadata(&trusted_bucket_name(bucket))
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let key_for_delete = key.clone();
    let handle = thread::spawn(move || {
        let res = deleter.delete_object(&delete_object_request(
            bucket,
            &key_for_delete,
            None,
            test_requester(),
            false,
            NO_DELETE,
        ));
        tx.send(res).unwrap();
    });

    assert_eq!(event_rx.recv().unwrap(), LockWaitEvent::Progress);
    assert!(
        rx.try_recv().is_err(),
        "delete_object returned before bucket metadata hold was released"
    );
    drop(bucket_metadata);
    let deleted = rx
        .recv()
        .expect("delete_object should complete after bucket metadata hold is released")
        .unwrap();
    assert!(!deleted.delete_marker);
    assert!(matches!(
        admin.get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                bucket,
                &key,
                None,
                test_requester(),
                None
            ),
            cond: NO_READ,
        }),
        Err(ServerError::ObjectNotFound { .. })
    ));
    handle.join().unwrap();
}

#[test]
fn complete_multipart_upload_does_not_deadlock_when_bucket_policy_shares_pg() {
    let tmp = test_util::tempdir();
    let bucket = "bucket-complete-same-pg";
    let pg_ids: Vec<u32> = (0..METADATA_FANOUT_TEST_PG_COUNT).collect();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &pg_ids);
    let admin = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );
    let completer = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&storage_cluster),
    );

    admin
        .create_bucket_for_owner("default-owner", bucket, false)
        .unwrap();
    put_bucket_policy_test(
        &admin,
        bucket,
        r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"default-owner"},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket-complete-same-pg/*"}]}"#,
        test_requester(),
        None,
    )
    .unwrap();

    let key = find_key_with_object_pg_eq_bucket_pg(&admin, bucket, "same-pg");

    let (upload_id, parts) = create_upload_with_parts(&admin, bucket, &key, &[(1, b"part")]);

    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let (event_tx, event_rx) = mpsc::channel();
    let event_tx_hook = event_tx.clone();
    let _hook_guard = install_reclamation_test_hooks(ReclamationTestHooks {
        target: Some((bucket.to_string(), key.clone())),
        probe_multipart_complete_auth_lookup: true,
        after_multipart_complete_pre_commit: Some(Arc::new(move || {
            let _ = event_tx_hook.send(LockWaitEvent::Progress);
        })),
        ..ReclamationTestHooks::default()
    });
    let (tx, rx) = mpsc::channel();
    let event_tx_complete = event_tx.clone();
    let key_for_complete = key.clone();
    let handle = thread::spawn(move || {
        let res = completer.complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                bucket,
                &key_for_complete,
                &upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,
            expected_object_size: None,
            cond: &WriteCondition::default(),
            sse_customer: None,
        });
        let _ = event_tx_complete.send(LockWaitEvent::CompletedEarly);
        tx.send(res).unwrap();
    });

    let event = event_rx.recv().unwrap();
    let res = rx
        .recv()
        .expect("complete_multipart_upload should not deadlock on bucket policy lookup");
    assert_eq!(
        event,
        LockWaitEvent::Progress,
        "complete_multipart_upload returned before the expected progress point: {res:?}"
    );
    assert!(
        res.is_ok(),
        "complete_multipart_upload should succeed when bucket policy shares the metadata PG: {res:?}"
    );
    handle.join().unwrap();
}

#[test]
fn delete_bucket_rejects_active_stream_put_session() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let session_id = begin_stream_put_test(&coord, "bucket", "key").unwrap();
    let err = delete_bucket_test(&coord, "bucket").unwrap_err();
    assert!(matches!(err, ServerError::BucketNotEmpty));

    coord
        .abort_stream_put("bucket", "key", &session_id)
        .unwrap();
    delete_bucket_test(&coord, "bucket").unwrap();
    wait_until_bucket_gone(&coord, "bucket");
}

#[test]
fn put_get_object() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let headers = [("Content-Type", "text/plain")];
    let metadata = MetadataBlob::from_headers(&headers).unwrap();
    let system_metadata = SystemMetadata::from_headers(&headers).unwrap();
    let result = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "hello.txt",
                test_requester(),
                None,
            ),
            data: b"Hello, world!",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    assert!(!result.etag.is_empty());

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "hello.txt",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), b"Hello, world!");
    assert_eq!(obj.size, 13);
    assert_eq!(
        obj.system_metadata.content_type().map(|v| v.as_str()),
        Some("text/plain")
    );
}

#[test]
fn put_get_with_metadata() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let headers = [
        ("Content-Type", "application/json"),
        ("X-Amz-Meta-Author", "alice"),
        ("X-Amz-Meta-Version", "42"),
    ];
    let metadata = MetadataBlob::from_headers(&headers).unwrap();
    let system_metadata = SystemMetadata::from_headers(&headers).unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj", test_requester(), None),
            data: b"{}",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), b"{}");
    assert_eq!(
        obj.system_metadata.content_type().map(|v| v.as_str()),
        Some("application/json")
    );
    assert_eq!(obj.metadata.get("x-amz-meta-author"), Some("alice"));
    assert_eq!(obj.metadata.get("x-amz-meta-version"), Some("42"));
}

#[test]
fn head_object() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let metadata = MetadataBlob::from_headers(&[("Content-Type", "text/plain")]).unwrap();
    let system_metadata = SystemMetadata::from_headers(&[("Content-Type", "text/plain")]).unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &metadata,
            system_metadata: &system_metadata,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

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
    assert_eq!(head.size, 4);
    assert_eq!(
        head.system_metadata.content_type().map(|v| v.as_str()),
        Some("text/plain")
    );
}

#[test]
fn overwrite_object() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let obj = coord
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
    assert_eq!(obj.body.read_all().unwrap(), b"v2");
}

#[test]
fn empty_object() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "empty", test_requester(), None),
            data: b"",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let payload = coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("empty"),
            put.version_id,
        )
        .unwrap();
    assert_eq!(
        payload.layout(),
        vec![storage::test_support::TestObjectSegmentObservation {
            segment_index: 0,
            size: 0,
            has_nonzero_stored_checksum: true,
        }]
    );

    let obj = coord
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
    assert_eq!(obj.body.read_all().unwrap(), b"");
    assert_eq!(obj.size, 0);
}

#[test]
fn delete_object_then_get_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();

    let err = coord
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
        .unwrap_err();
    assert!(matches!(err, ServerError::ObjectNotFound { .. }));
}

#[test]
fn delete_object_eventually_reclaims_simple_shards() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_without_reclaim_sweeper(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"simple-data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    assert_eq!(payload.segment_count(), 1);
    let reclaim_subject = storage::test_support::capture_object_payload_reclaim_subject(
        &coord.storage_node(),
        &bucket,
        &key,
        VersionId::Null,
    )
    .unwrap();

    coord
        .delete_object(&delete_object_request(
            "bucket",
            "key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();

    reclaim_object_payload(&coord, &reclaim_subject);
    assert!(coord
        .storage_node()
        .test_object_payload_snapshot_is_fully_absent(&payload)
        .unwrap());
}

#[test]
fn read_discovered_corrupt_shard_queues_background_repair_without_inline_rewrite() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"foreground read should not rewrite corrupt shard inline";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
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
    assert_eq!(result.body.read_all().unwrap(), data);

    assert!(
        storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap(),
        "foreground read recovery must not rewrite the damaged shard inline"
    );
    assert!(
        storage::test_support::object_payload_shard_fault_has_pending_repair(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
    assert!(
        storage::test_support::take_object_payload_shard_fault_repair_wake(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap(),
        "successful read recovery should leave a background repair wake hint"
    );
}

#[test]
fn repair_wake_selection_preserves_unrelated_payload_work() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let mut faults = Vec::new();
    for (key, data) in [
        ("first", b"first repair payload".as_slice()),
        ("second", b"second repair payload".as_slice()),
    ] {
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", key, test_requester(), None),
                data,
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,
                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
        let payload = coord
            .storage_node()
            .test_capture_object_payload(
                &trusted_bucket_name("bucket"),
                &trusted_object_key(key),
                VersionId::Null,
            )
            .unwrap();
        let fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
            &coord.storage_node(),
            &payload,
        )
        .unwrap();
        let result = coord
            .get_object(&GetObjectRequest {
                sse_customer: None,
                object: object_version_request_with_expected_owner(
                    "bucket",
                    key,
                    None,
                    test_requester(),
                    None,
                ),
                cond: NO_READ,
            })
            .unwrap();
        assert_eq!(result.body.read_all().unwrap(), data);
        faults.push(fault);
    }

    assert!(
        storage::test_support::take_object_payload_shard_fault_repair_wake(
            &coord.storage_node(),
            &faults[1],
        )
        .unwrap(),
        "second payload repair wake exists"
    );
    assert!(
        storage::test_support::take_object_payload_shard_fault_repair_wake(
            &coord.storage_node(),
            &faults[0],
        )
        .unwrap(),
        "selecting the second payload must preserve the first wake"
    );
}

#[test]
fn repair_wake_selection_preserves_another_shard_of_the_same_payload() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"one payload with two independently queued shard repairs";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let payload = coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name("bucket"),
            &trusted_object_key("key"),
            VersionId::Null,
        )
        .unwrap();
    let faults = storage::test_support::schedule_object_payload_data_shard_repair_wakes(
        &coord.storage_node(),
        &payload,
        2,
    )
    .unwrap();

    assert!(
        storage::test_support::take_object_payload_shard_fault_wakes_in_reverse(
            &coord.storage_node(),
            &faults,
        )
        .unwrap(),
        "selecting the later shard first must preserve the earlier shard's wake"
    );
}

#[test]
fn copy_object_discovered_corrupt_source_shard_queues_background_repair() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"copy should recover its source and queue repair";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::managed(ManagedEncryptionAlgorithm::Aes256),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let source_key = trusted_object_key("src");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &source_key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    coord
        .copy_object(&CopyObjectRequest {
            source: copy_source("bucket", "src", None),
            destination: object_request_with_expected_owner(
                "bucket",
                "dst",
                test_requester(),
                None,
            ),
            dst_condition: NO_WRITE,
            directive: MetadataDirective::Copy,
            website_redirect_location: None,
            tagging: TaggingDirective::Copy,
            acl: NO_PUT_OBJECT_ACL.into(),
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            destination_encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
        })
        .unwrap();
    let copied = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "dst",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(copied.body.read_all().unwrap(), data);

    assert!(
        storage::test_support::object_payload_shard_fault_has_pending_repair(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
}

#[test]
fn upload_part_copy_discovered_corrupt_source_shard_queues_background_repair() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"upload part copy should recover its source and queue repair";
    let metadata = MetadataBlob::new();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "src", test_requester(), None),
            data,
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let upload = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "dst", test_requester(), None),
            metadata: &metadata,
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,
            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let source_key = trusted_object_key("src");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &source_key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let part = coord
        .upload_part_copy(&UploadPartCopyRequest {
            source: copy_source("bucket", "src", None),
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            part_number: 1,
            copy_source_range: None,
            policy_context: PutObjectPolicyContext::default(),
            source_sse_customer: None,
            sse_customer: None,
        })
        .unwrap();
    coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "dst",
                &upload.upload_id,
                test_requester(),
                None,
            ),
            parts: &[CompletePart {
                part_number: 1,
                etag: part.etag,
                checksum: None,
            }],
            claimed_checksum: None,
            expected_object_size: None,
            cond: NO_WRITE,
            sse_customer: None,
        })
        .unwrap();
    let copied = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "dst",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(copied.body.read_all().unwrap(), data);

    assert!(
        storage::test_support::object_payload_shard_fault_has_pending_repair(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
}

#[test]
fn retained_read_skips_repair_record_after_admitted_route_expiry_without_publication() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let _serial = RECLAMATION_TEST_SERIAL
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap();
    let tmp = test_util::tempdir();
    let initial = open_test_storage_cluster(tmp.path(), &[0]);
    let initial_coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&initial));
    initial_coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"expired retained read must not record repair through renewed raw authority";
    test_helpers::put_object(
        &initial_coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let time = storage::test_support::test_time_override_guard(1_000);
    let cluster = process_local_cluster_with_route_map_validity(
        &initial,
        RouteMapValidity::until_ms(5_000).unwrap(),
    );
    let coord = setup_same_process_coordinator_with_storage_cluster_without_background_sweepers(
        Arc::clone(&cluster),
    );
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
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = cluster
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    cluster.test_store_route_map_validity(RouteMapValidity::until_ms(10_000).unwrap());
    time.set(6_000);
    assert_eq!(result.body.read_all().unwrap(), data);
    assert!(
        storage::test_support::object_payload_shard_fault_has_no_pending_repair(
            &cluster,
            &corrupt_fault,
        )
        .unwrap(),
        "expired admitted authority must not record repair through the renewed raw route"
    );
}

#[test]
fn shard_repair_worker_retries_after_transient_shard_read_error() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let time = storage::test_support::test_time_override_guard(1_000);
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = Coordinator::new_with_background_sweeper_factories_for_storage_cluster(
        Arc::clone(&storage_cluster),
        "us-east-1".to_string(),
        None,
        Some(test_sse_s3_provider()),
        (
            false,
            false,
            |_, _| Ok(LifecycleSweeper::disabled()),
            |storage_handle| Ok(ShardScavengerSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardRepairSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardBackfillSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(StreamSessionSweeper::disabled(storage_handle.clone())),
        ),
    )
    .unwrap();

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"background shard repair retries transient read failure";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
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
    assert_eq!(result.body.read_all().unwrap(), data);

    let read_failure =
        storage_cluster.test_fail_next_repair_payload_shard_read_with_resource_exhaustion();
    let repair = storage::StorageShardRepairSweeper::disabled(test_storage_route_handle(
        Arc::clone(&storage_cluster),
    ));
    assert!(repair.test_repair_one_pending());
    assert!(
        storage::test_support::object_payload_shard_fault_has_recorded_repair_error(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
    assert!(read_failure.invocation_count() > 0);

    time.set(2_001);
    assert!(repair.test_repair_one_pending());
    assert!(
        storage::test_support::object_payload_shard_fault_has_no_pending_repair(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
    assert!(
        !storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap(),
        "retry should rewrite the corrupt shard after transient failure"
    );
}

#[test]
fn shard_repair_worker_records_unrecoverable_repair_without_partial_write() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = Coordinator::new_with_background_sweeper_factories_for_storage_cluster(
        Arc::clone(&storage_cluster),
        "us-east-1".to_string(),
        None,
        Some(test_sse_s3_provider()),
        (
            false,
            false,
            |_, _| Ok(LifecycleSweeper::disabled()),
            |storage_handle| Ok(ShardScavengerSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardRepairSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardBackfillSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(StreamSessionSweeper::disabled(storage_handle.clone())),
        ),
    )
    .unwrap();

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"background shard repair fails closed when too many shards are unavailable";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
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
    assert_eq!(result.body.read_all().unwrap(), data);

    let additional_losses =
        storage::test_support::inject_object_payload_additional_data_losses_beyond_parity(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap();

    let repair = storage::StorageShardRepairSweeper::disabled(test_storage_route_handle(
        Arc::clone(&storage_cluster),
    ));
    assert!(repair.test_repair_one_pending());
    assert!(
        storage::test_support::object_payload_shard_fault_has_recorded_repair_error(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
    assert!(storage::test_support::object_payload_shard_fault_remains(
        &coord.storage_node(),
        &corrupt_fault,
    )
    .unwrap());
    assert!(
        storage::test_support::object_payload_shard_faults_remain(
            &coord.storage_node(),
            &additional_losses,
        )
        .unwrap(),
        "unrecoverable repair should not recreate any shard from an insufficient EC set"
    );
}

#[test]
fn shard_repair_worker_repairs_read_discovered_corrupt_shard() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster(tmp.path(), &[0]);
    let coord = Coordinator::new_with_background_sweeper_factories_for_storage_cluster(
        storage_cluster,
        "us-east-1".to_string(),
        None,
        Some(test_sse_s3_provider()),
        (
            false,
            false,
            |_, _| Ok(LifecycleSweeper::disabled()),
            |storage_handle| Ok(ShardScavengerSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardRepairSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(ShardBackfillSweeper::disabled(storage_handle.clone())),
            |storage_handle| Ok(StreamSessionSweeper::disabled(storage_handle.clone())),
        ),
    )
    .unwrap();

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"background shard repair worker payload";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, VersionId::Null)
        .unwrap();
    let corrupt_fault = storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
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
    assert_eq!(result.body.read_all().unwrap(), data);

    assert!(coord._shard_repair_sweeper.test_repair_one_pending());
    assert!(
        storage::test_support::object_payload_shard_fault_has_no_pending_repair(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap()
    );
    let repaired = coord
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
    assert_eq!(repaired.body.read_all().unwrap(), data);
    assert!(
        !storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &corrupt_fault,
        )
        .unwrap(),
        "repair should rewrite the corrupt shard file"
    );
}

fn setup_deleted_object_reclaim_test(
    payload: &[u8],
) -> (
    test_util::TempDir,
    Coordinator,
    BucketName,
    ObjectKey,
    storage::test_support::TestObjectPayloadReclaimSubject,
) {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_without_reclaim_sweeper(tmp.path());
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");

    coord
        .create_bucket_for_owner("default-owner", bucket.as_str(), false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                bucket.as_str(),
                key.as_str(),
                test_requester(),
                None,
            ),
            data: payload,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let reclaim_subject = storage::test_support::capture_object_payload_reclaim_subject(
        &coord.storage_node(),
        &bucket,
        &key,
        VersionId::Null,
    )
    .unwrap();
    coord
        .delete_object(&delete_object_request(
            bucket.as_str(),
            key.as_str(),
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();

    (tmp, coord, bucket, key, reclaim_subject)
}

#[test]
fn reclaim_zero_apply_failure_releases_claim_after_pending_slot_cleanup() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let (_tmp, coord, bucket, key, reclaim_subject) =
        setup_deleted_object_reclaim_test(b"claim-release-after-zero-apply");

    let apply_guard = coord
        .storage_node()
        .test_install_object_metadata_command_stale_apply_once(
            &bucket,
            &key,
            MetadataCommandApplyTestKind::DeleteObjectPayloadReclaim,
        );

    let error = coord
        .read_runtime()
        .try_reclaim_object_payload(&reclaim_subject)
        .unwrap_err();
    assert_pressure_evidence(&error, "store_topology_failure");

    drop(apply_guard);
    assert!(
        coord
            .read_runtime()
            .try_reclaim_object_payload(&reclaim_subject)
            .unwrap(),
        "retry must complete rather than defer behind a leaked reclaim claim"
    );
    assert!(
        !storage::test_support::object_payload_has_reclaim_root(
            &coord.storage_node(),
            &reclaim_subject,
        )
        .unwrap(),
        "completed retry must remove the durable reclaim root"
    );
}

#[test]
fn reclaim_route_failure_after_claim_acquisition_releases_claim() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let (_tmp, coord, _bucket, _key, reclaim_subject) =
        setup_deleted_object_reclaim_test(b"claim-release-after-route-failure");

    let claim_guard = coord
        .storage_node()
        .test_fail_route_after_reclaim_claim_acquired();

    let error = coord
        .read_runtime()
        .try_reclaim_object_payload(&reclaim_subject)
        .unwrap_err();
    assert_eq!(claim_guard.invocation_count(), 1);
    assert_pressure_evidence(&error, "store_topology_failure");
    assert!(
        !storage::test_support::object_payload_reclaim_is_active(
            &coord.storage_node(),
            &reclaim_subject,
        ),
        "failure before reclaim admission must not create a process-local active slot"
    );

    drop(claim_guard);
    assert!(
        coord
            .read_runtime()
            .try_reclaim_object_payload(&reclaim_subject)
            .unwrap(),
        "retry must not defer behind the claim acquired by the failed attempt"
    );
    assert!(
        !storage::test_support::object_payload_has_reclaim_root(
            &coord.storage_node(),
            &reclaim_subject,
        )
        .unwrap(),
        "completed retry must remove the durable reclaim root"
    );
}

#[test]
fn reclaim_ownership_lookup_failure_clears_active_reclaim_slot() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let (_tmp, coord, bucket, key, reclaim_subject) =
        setup_deleted_object_reclaim_test(b"claim-ownership-lookup-failure");

    let _apply_guard = coord
        .storage_node()
        .test_install_object_metadata_command_stale_apply_once(
            &bucket,
            &key,
            MetadataCommandApplyTestKind::DeleteObjectPayloadReclaim,
        );
    let lookup_guard = coord.storage_node().test_fail_reclaim_ownership_lookup();

    let error = coord
        .read_runtime()
        .try_reclaim_object_payload(&reclaim_subject)
        .unwrap_err();
    assert_eq!(lookup_guard.invocation_count(), 1);
    assert_pressure_evidence(&error, "store_topology_failure");
    assert!(
        !storage::test_support::object_payload_reclaim_is_active(
            &coord.storage_node(),
            &reclaim_subject,
        ),
        "ownership uncertainty must retain the fence without stranding the process-local active slot"
    );
    assert!(
        storage::test_support::object_payload_has_reclaim_root(
            &coord.storage_node(),
            &reclaim_subject,
        )
        .unwrap(),
        "ownership uncertainty must preserve the durable reclaim root"
    );
}

#[test]
fn reclaim_claim_release_failure_clears_active_reclaim_slot() {
    let _storage_serial = STORAGE_TEST_HOOK_SERIAL
        .get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap();
    let (_tmp, coord, bucket, key, reclaim_subject) =
        setup_deleted_object_reclaim_test(b"claim-release-failure");

    let _apply_guard = coord
        .storage_node()
        .test_install_object_metadata_command_stale_apply_once(
            &bucket,
            &key,
            MetadataCommandApplyTestKind::DeleteObjectPayloadReclaim,
        );
    let release_guard = coord.storage_node().test_fail_reclaim_claim_release();

    let error = coord
        .read_runtime()
        .try_reclaim_object_payload(&reclaim_subject)
        .unwrap_err();
    assert_eq!(release_guard.invocation_count(), 1);
    assert!(
        matches!(
            error,
            ServerError::Store(ref failure)
                if failure.class() == storage::StoreOperationFailureClass::Other
        ),
        "claim release failure should be returned, got {error:?}"
    );
    assert!(
        !storage::test_support::object_payload_reclaim_is_active(
            &coord.storage_node(),
            &reclaim_subject,
        ),
        "claim release uncertainty must retain the fence without stranding the process-local active slot"
    );
    assert!(
        storage::test_support::object_payload_has_reclaim_root(
            &coord.storage_node(),
            &reclaim_subject,
        )
        .unwrap(),
        "claim release uncertainty must preserve the durable reclaim root"
    );
}

#[test]
fn delete_nonexistent_object_is_ok() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    // Should not error
    coord
        .delete_object(&delete_object_request(
            "bucket",
            "no-such-key",
            None,
            test_requester(),
            false,
            NO_DELETE,
        ))
        .unwrap();
}

#[test]
fn list_objects() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a/1", test_requester(), None),
            data: b"1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a/2", test_requester(), None),
            data: b"2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "b/1", test_requester(), None),
            data: b"3",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert_eq!(result.objects.len(), 3);
    // Should be sorted
    assert_eq!(result.objects[0].key, "a/1");
    assert_eq!(result.objects[1].key, "a/2");
    assert_eq!(result.objects[2].key, "b/1");
}

#[test]
fn list_objects_with_prefix() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/cat.jpg",
                test_requester(),
                None,
            ),
            data: b"cat",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/dog.jpg",
                test_requester(),
                None,
            ),
            data: b"dog",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "docs/readme.md",
                test_requester(),
                None,
            ),
            data: b"md",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: Some("photos/"),
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert_eq!(result.objects.len(), 2);
}

#[test]
fn list_objects_with_delimiter() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/cat.jpg",
                test_requester(),
                None,
            ),
            data: b"cat",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/dog.jpg",
                test_requester(),
                None,
            ),
            data: b"dog",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "docs/readme.md",
                test_requester(),
                None,
            ),
            data: b"md",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "root.txt",
                test_requester(),
                None,
            ),
            data: b"root",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert_eq!(result.objects.len(), 1);
    assert_eq!(result.objects[0].key, "root.txt");
    assert!(result.common_prefixes.contains(&"photos/".to_string()));
    assert!(result.common_prefixes.contains(&"docs/".to_string()));
}

#[test]
fn put_get_object_trailing_slash_key() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "folder/", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "folder/",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), b"data");
    assert_eq!(obj.size, 4);
}

// ── Opaque storage fault scenarios for EC tests ────────────────────

fn capture_object_payload_for_test(
    coord: &Coordinator,
    bucket: &str,
    key: &str,
) -> storage::test_support::TestObjectPayloadSnapshot {
    coord
        .storage_node()
        .test_capture_object_payload(
            &trusted_bucket_name(bucket),
            &trusted_object_key(key),
            VersionId::Null,
        )
        .unwrap()
}

// ── EC fault injection tests ────────────────────────────────────

fn setup_ec_fault_injection_coordinator(dir: &std::path::Path) -> Coordinator {
    setup_coordinator_with_pg_count_without_background_sweepers(dir, DEFAULT_TEST_PG_COUNT)
}

#[test]
fn ec_reconstruction_after_shard_loss() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"This data should survive shard loss!";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "resilient",
                test_requester(),
                None,
            ),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "resilient");
    storage::test_support::inject_object_payload_first_data_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    // Get should still succeed via EC reconstruction
    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "resilient",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);
}

#[test]
fn ec_drop_one_data_shard_get() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC single shard loss test data";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj1", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj1");
    storage::test_support::inject_object_payload_first_data_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj1",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);
}

#[test]
fn ec_degraded_read_reuses_reconstruction_scratch() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = vec![5u8; INTERNAL_SEGMENT_SIZE];
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "obj-reconstruct",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj-reconstruct");
    storage::test_support::inject_object_payload_first_data_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    assert_eq!(coord.payload_buffer_pool.allocation_count(), 0);
    assert_eq!(
        coord
            .storage_node()
            .test_default_payload_ec_scratch_allocation_count(),
        1
    );

    let metrics_before = observability::metrics_snapshot();
    let first = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj-reconstruct",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(first.body.read_all().unwrap(), data);
    assert_eq!(coord.payload_buffer_pool.allocation_count(), 1);
    assert_eq!(
        coord
            .storage_node()
            .test_default_payload_ec_scratch_allocation_count(),
        1
    );
    let metrics_after_first = observability::metrics_snapshot();
    assert_eq!(
        metrics_after_first.payload_read_repair_fallback_total,
        metrics_before.payload_read_repair_fallback_total + 1
    );
    assert!(
        metrics_after_first.payload_read_reconstructed_bytes_total
            > metrics_before.payload_read_reconstructed_bytes_total
    );

    let second = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj-reconstruct",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(second.body.read_all().unwrap(), data);
    assert_eq!(coord.payload_buffer_pool.allocation_count(), 1);
    assert_eq!(
        coord
            .storage_node()
            .test_default_payload_ec_scratch_allocation_count(),
        1
    );
}

#[test]
fn ec_drop_m_shards_at_limit() {
    if !backend_supports_parity_recovery() {
        return;
    }
    // Config: k=4, m=2. Dropping exactly m=2 shards should still recover.
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC m-shard loss limit test data";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj2", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj2");
    storage::test_support::inject_object_payload_data_shard_losses(
        &coord.storage_node(),
        &payload,
        2,
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj2",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);
}

#[test]
fn ec_drop_m_plus_one_shards_fails() {
    // Config: k=4, m=2. Dropping m+1=3 shards should fail.
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC m+1 shard loss test data";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj3", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj3");
    storage::test_support::inject_object_payload_data_shard_losses(
        &coord.storage_node(),
        &payload,
        3,
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj3",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let err = obj.body.read_all().unwrap_err();
    assert!(
        matches!(
            err,
            ServerError::ObjectRead(ref failure)
                if failure.kind() == storage::ObjectReadFailureKind::InternalError
        ),
        "unrecoverable payload loss must not be reported as NoSuchKey: {err:?}"
    );
    assert_eq!(err.http_status(), 500);
    assert_eq!(err.s3_error_code(), "InternalError");
}

#[test]
fn ec_corrupt_one_data_shard_recovery() {
    if !backend_supports_parity_recovery() {
        return;
    }
    // Corrupt shard 0 on disk. PgStore detects CRC mismatch, EC reconstructs.
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC corruption recovery test data";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj4", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj4");
    storage::test_support::inject_object_payload_first_data_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj4",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);
}

#[test]
fn cobblestone_range_authentication_failure_uses_full_witness_reconstruction() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data: Vec<u8> = (0..2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "cobblestone-range-corrupt",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "cobblestone-range-corrupt");
    storage::test_support::inject_object_payload_first_record_failure(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let start = (argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN - 3) as u64;
    let end = (argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 4) as u64;
    let metrics_before = observability::metrics_snapshot();
    let object = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "cobblestone-range-corrupt",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start, end },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(
        object.body.read_all().unwrap(),
        data[start as usize..=end as usize]
    );
    let metrics_after = observability::metrics_snapshot();
    assert_eq!(
        metrics_after.payload_read_repair_fallback_total,
        metrics_before.payload_read_repair_fallback_total + 1,
        "failed selected-record authentication must enter the full witness-backed path"
    );
    assert!(
        metrics_after.payload_read_reconstructed_bytes_total
            > metrics_before.payload_read_reconstructed_bytes_total
    );
}

#[test]
fn cobblestone_full_read_streams_authenticated_prefix_before_late_reconstruction() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data: Vec<u8> = (0..2 * argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN + 37)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "cobblestone-late-corrupt",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "cobblestone-late-corrupt");
    storage::test_support::inject_object_payload_second_record_failure(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let object = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "cobblestone-late-corrupt",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let before = observability::metrics_snapshot();
    let mut body = object.body;
    let first = body
        .next_chunk(INTERNAL_SEGMENT_SIZE)
        .unwrap()
        .expect("first authenticated record must be available before the later fault");
    assert_eq!(
        first.as_ref(),
        &data[..argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN]
    );
    let after_first = observability::metrics_snapshot();
    assert_eq!(
        after_first.payload_read_repair_fallback_total, before.payload_read_repair_fallback_total,
        "the first response chunk must not wait for later-shard recovery"
    );

    let mut actual = first.as_ref().to_vec();
    while let Some(chunk) = body.next_chunk(INTERNAL_SEGMENT_SIZE).unwrap() {
        actual.extend_from_slice(chunk.as_ref());
    }
    assert_eq!(actual, data);
    let after = observability::metrics_snapshot();
    assert_eq!(
        after.payload_read_repair_fallback_total,
        before.payload_read_repair_fallback_total + 1,
        "the later corrupted systematic shard must enter full witness reconstruction"
    );
    assert!(
        after.payload_read_reconstructed_bytes_total
            > before.payload_read_reconstructed_bytes_total
    );
}

#[test]
fn cobblestone_terminal_record_failure_recovers_withheld_preceding_record() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let chunk_len = argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN;
    let data: Vec<u8> = (0..2 * chunk_len + 37)
        .map(|index| u8::try_from(index % 251).unwrap())
        .collect();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "cobblestone-terminal-corrupt",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "cobblestone-terminal-corrupt");
    storage::test_support::inject_object_payload_terminal_record_failure(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let object = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "cobblestone-terminal-corrupt",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let before = observability::metrics_snapshot();
    let mut body = object.body;
    let first = body
        .next_chunk(INTERNAL_SEGMENT_SIZE)
        .unwrap()
        .expect("first authenticated record must precede terminal-record recovery");
    assert_eq!(first.as_ref(), &data[..chunk_len]);
    let after_first = observability::metrics_snapshot();
    assert_eq!(
        after_first.payload_read_repair_fallback_total, before.payload_read_repair_fallback_total,
        "the first record must be emitted without waiting for terminal-record recovery"
    );
    assert_eq!(
        after_first.payload_read_aead_records_total - before.payload_read_aead_records_total,
        1
    );
    assert_eq!(
        after_first.payload_read_decrypted_bytes_total - before.payload_read_decrypted_bytes_total,
        u64::try_from(chunk_len).unwrap()
    );

    let recovered = body
        .next_chunk(INTERNAL_SEGMENT_SIZE)
        .unwrap()
        .expect("terminal fallback must recover the withheld preceding record and terminal bytes");
    assert_eq!(
        recovered.as_ref(),
        &data[chunk_len..],
        "fallback must restore the authenticated-but-withheld preceding record exactly once"
    );
    assert!(body.next_chunk(INTERNAL_SEGMENT_SIZE).unwrap().is_none());

    let after = observability::metrics_snapshot();
    assert_eq!(
        after.payload_read_repair_fallback_total,
        before.payload_read_repair_fallback_total + 1,
        "terminal-tag failure must enter full witness reconstruction"
    );
    assert!(
        after.payload_read_reconstructed_bytes_total
            > before.payload_read_reconstructed_bytes_total
    );
    assert_eq!(
        after.payload_read_aead_records_total - before.payload_read_aead_records_total,
        6,
        "the direct path must attempt three records and fallback must authenticate all three again"
    );
    assert_eq!(
        after.payload_read_decrypted_bytes_total - before.payload_read_decrypted_bytes_total,
        u64::try_from(2 * chunk_len + data.len()).unwrap(),
        "the preceding record authenticates in the failed terminal window before complete fallback decryption"
    );
}

#[test]
fn cancelling_cobblestone_read_after_authenticated_prefix_releases_payload_leases() {
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let chunk_len = argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN;
    let data = vec![b'c'; 2 * chunk_len + 37];
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "cobblestone-cancelled-read",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "cobblestone-cancelled-read");
    let object = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "cobblestone-cancelled-read",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    let mut body = object.body;
    assert!(
        storage::test_support::object_payload_snapshot_has_exact_shard_owner_leases(
            &coord.storage_node(),
            &payload,
        )
        .unwrap(),
        "the live reader must hold its exact deletion-exclusion leases"
    );

    let emitted = body
        .next_chunk(chunk_len)
        .unwrap()
        .expect("the first authenticated record must be emitted");
    assert_eq!(emitted.as_ref(), &data[..chunk_len]);
    assert!(
        storage::test_support::object_payload_snapshot_has_exact_shard_owner_leases(
            &coord.storage_node(),
            &payload,
        )
        .unwrap(),
        "an incomplete reader must retain its deletion-exclusion leases"
    );

    drop(body);
    assert!(
        storage::test_support::object_payload_snapshot_has_no_leases(
            &coord.storage_node(),
            &payload,
        )
        .unwrap(),
        "cancelling after an emitted prefix must release every payload lease"
    );
    assert_eq!(emitted.as_ref(), &data[..chunk_len]);
}

#[test]
fn cobblestone_authenticated_payload_with_padding_crc_mismatch_schedules_repair() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_coordinator_with_pg_count_without_background_sweepers(tmp.path(), 1);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let chunk_len = argmin_crypto::cobblestone::COBBLESTONE_CHUNK_LEN;
    let data = vec![b'p'; 2 * chunk_len + 37];
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "cobblestone-padding-crc",
                test_requester(),
                None,
            ),
            data: &data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,
            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "cobblestone-padding-crc");
    let padding_fault =
        storage::test_support::inject_object_payload_first_segment_padding_corruption(
            &coord.storage_node(),
            &payload,
        )
        .unwrap();
    let metrics_before = observability::metrics_snapshot();
    let object = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "cobblestone-padding-crc",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(object.body.read_all().unwrap(), data);
    let metrics_after = observability::metrics_snapshot();
    assert_eq!(
        metrics_after.payload_read_repair_fallback_total,
        metrics_before.payload_read_repair_fallback_total + 1,
        "a late physical CRC mismatch must enter witness-backed reconstruction"
    );
    assert!(
        storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &padding_fault,
        )
        .unwrap(),
        "foreground diagnostic recovery must not rewrite padding inline"
    );
    assert!(
        storage::test_support::object_payload_shard_fault_has_pending_repair(
            &coord.storage_node(),
            &padding_fault,
        )
        .unwrap(),
        "the durable witness must authorize repair of the exact padding-corrupt shard"
    );
    assert!(
        storage::test_support::take_object_payload_shard_fault_repair_wake(
            &coord.storage_node(),
            &padding_fault,
        )
        .unwrap(),
        "the physical diagnostic must wake the background repair worker"
    );
}

#[test]
fn ec_range_get_with_missing_shard() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"Hello, World! Range test with EC recovery";
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj5", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("obj5");
    let payload = coord
        .storage_node()
        .test_capture_object_payload(&bucket, &key, put.version_id)
        .unwrap();

    storage::test_support::inject_object_payload_first_data_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    // Range get should still succeed via EC reconstruction
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj5",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 0, end: 4 },
            cond: NO_READ,
        })
        .unwrap();
    assert!(
        storage::test_support::object_payload_snapshot_has_exact_shard_owner_leases(
            &coord.storage_node(),
            &payload,
        )
        .unwrap(),
        "degraded EC range read should hold handles for the selected recovery shard-owner set"
    );
    assert_eq!(result.body.read_all().unwrap(), b"Hello");
    assert!(
        storage::test_support::object_payload_snapshot_has_no_leases(
            &coord.storage_node(),
            &payload,
        )
        .unwrap(),
        "degraded EC range read should release shard-owner handles after body consumption"
    );
}

#[test]
fn ec_drop_parity_shard_data_still_works() {
    if !backend_supports_parity_recovery() {
        return;
    }
    // Delete parity shard (index k=4). Only data shards needed for normal read.
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC parity shard drop test";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj6", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj6");
    storage::test_support::inject_object_payload_first_parity_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj6",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);
}

#[test]
fn ec_healthy_read_skips_corrupt_parity_shards() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC healthy read should skip parity shards";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj7", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj7");

    let parity_fault = storage::test_support::inject_object_payload_first_parity_shard_corruption(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();
    assert!(storage::test_support::object_payload_shard_fault_remains(
        &coord.storage_node(),
        &parity_fault,
    )
    .unwrap());

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj7",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);

    assert!(
        storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &parity_fault,
        )
        .unwrap(),
        "healthy-path read should not touch an unneeded parity shard"
    );
}

#[test]
fn ec_reconstruction_stops_after_first_needed_parity_shard() {
    if !backend_supports_parity_recovery() {
        return;
    }
    let tmp = test_util::tempdir();
    let coord = setup_ec_fault_injection_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let data = b"EC reconstruction should stop after first needed parity";
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "obj8", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let payload = capture_object_payload_for_test(&coord, "bucket", "obj8");

    storage::test_support::inject_object_payload_first_data_shard_loss(
        &coord.storage_node(),
        &payload,
    )
    .unwrap();
    let unneeded_parity_fault =
        storage::test_support::inject_object_payload_last_parity_shard_corruption(
            &coord.storage_node(),
            &payload,
        )
        .unwrap();

    let obj = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "obj8",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(obj.body.read_all().unwrap(), data);

    assert!(
        storage::test_support::object_payload_shard_fault_remains(
            &coord.storage_node(),
            &unneeded_parity_fault,
        )
        .unwrap(),
        "reconstruction should stop once enough shards are present"
    );
}

#[test]
fn put_to_nonexistent_bucket_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "no-such-bucket",
                "key",
                test_requester(),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn get_nonexistent_object_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let err = coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "no-such-key",
                None,
                test_requester(),
                None,
            ),
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::ObjectNotFound { .. }));
}

#[test]
fn etag_consistency() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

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
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let obj = coord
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
    assert_eq!(result.etag, obj.etag);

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
    assert_eq!(result.etag, head.etag);
}

#[test]
fn list_objects_delimiter_with_continuation() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a/1", test_requester(), None),
            data: b"1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a/2", test_requester(), None),
            data: b"2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "b/1", test_requester(), None),
            data: b"3",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "c/1", test_requester(), None),
            data: b"4",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "root.txt",
                test_requester(),
                None,
            ),
            data: b"5",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // First page: max_keys=2 with delimiter
    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(
        result.objects.len() + result.common_prefixes.len(),
        2,
        "should return exactly 2 entries (objects + prefixes)"
    );
    assert!(result.is_truncated);
    assert!(result.next_continuation_token.is_some());

    // Second page using continuation token
    let token = result.next_continuation_token.unwrap();
    let result2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: Some(&token),
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert!(
        !result2.objects.is_empty() || !result2.common_prefixes.is_empty(),
        "continuation page should have entries"
    );
}

#[test]
fn list_objects_delimiter_continuation_skips_large_common_prefix() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    for i in 0..1500 {
        let key = format!("dir/file-{i:04}.txt");
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
                data: b"data",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,

                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "z.txt", test_requester(), None),
            data: b"z",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let page1 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(page1.objects.is_empty());
    assert_eq!(page1.common_prefixes, vec!["dir/".to_string()]);
    assert!(page1.is_truncated);

    let token = page1
        .next_continuation_token
        .as_deref()
        .expect("first page should return a continuation token")
        .to_string();
    let page2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: Some(&token),
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert_eq!(page2.common_prefixes, Vec::<String>::new());
    assert_eq!(page2.objects.len(), 1);
    assert_eq!(page2.objects[0].key, "z.txt");
    assert!(!page2.is_truncated);
}

#[test]
fn list_objects_delimiter_with_no_upper_bound_common_prefix_is_final_page() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let delimiter = "\u{10ffff}";

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a", test_requester(), None),
            data: b"a",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                &format!("{delimiter}child"),
                test_requester(),
                None,
            ),
            data: b"b",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let page1 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some(delimiter),
            continuation_token: None,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert_eq!(page1.objects.len(), 1);
    assert_eq!(page1.objects[0].key, "a");
    assert!(page1.common_prefixes.is_empty());
    assert!(page1.is_truncated);

    let token = page1
        .next_continuation_token
        .as_deref()
        .expect("first page should return a continuation token")
        .to_string();
    let page2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some(delimiter),
            continuation_token: Some(&token),
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(page2.objects.is_empty());
    assert_eq!(page2.common_prefixes, vec![delimiter.to_string()]);
    assert!(!page2.is_truncated);
    assert!(page2.next_continuation_token.is_none());
}

#[test]
fn list_objects_delimiter_continuation_with_boundary_token_does_not_panic() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let delimiter = "\x7f";
    let token = format!("{}{}", "a".repeat(1023), delimiter);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "z", test_requester(), None),
            data: b"z",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let page2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some(delimiter),
            continuation_token: Some(&token),
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert_eq!(page2.common_prefixes, Vec::<String>::new());
    assert_eq!(page2.objects.len(), 1);
    assert_eq!(page2.objects[0].key, "z");
    assert!(!page2.is_truncated);
    assert!(page2.next_continuation_token.is_none());
}

#[test]
fn list_objects_delimiter_common_prefix_boundary_falls_back_without_error() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    let delimiter = "\x7f";
    let common_prefix = format!("{}{}", "a".repeat(1023), delimiter);

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                &common_prefix,
                test_requester(),
                None,
            ),
            data: b"prefix",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "z", test_requester(), None),
            data: b"z",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let page1 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some(delimiter),
            continuation_token: None,
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(page1.objects.is_empty());
    assert_eq!(page1.common_prefixes, vec![common_prefix.clone()]);
    assert!(page1.is_truncated);

    let token = page1
        .next_continuation_token
        .as_deref()
        .expect("first page should return a continuation token")
        .to_string();
    assert_eq!(token, common_prefix);

    let page2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some(delimiter),
            continuation_token: Some(&token),
            max_keys: 1,
            requested_max_keys: Some(1),
        })
        .unwrap();
    assert!(page2.common_prefixes.is_empty());
    assert_eq!(page2.objects.len(), 1);
    assert_eq!(page2.objects[0].key, "z");
    assert!(!page2.is_truncated);
    assert!(page2.next_continuation_token.is_none());
}

#[test]
fn list_objects_max_keys_counts_prefixes() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    // Create many prefixed objects to ensure common_prefixes count toward max_keys
    for i in 0..10 {
        let key = format!("dir{i}/file.txt");
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
                data: b"data",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,

                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 3,
            requested_max_keys: Some(3),
        })
        .unwrap();
    // With delimiter "/", all entries become common prefixes
    assert_eq!(result.common_prefixes.len(), 3);
    assert!(result.is_truncated);
}

#[test]
fn put_object_to_nonexistent_bucket_no_orphaned_shards() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    // Don't create bucket — put should fail at bucket check before writing shards
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("no-bucket", "key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn delete_nonexistent_bucket_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = delete_bucket_test(&coord, "no-such-bucket").unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn list_objects_no_delimiter_truncated() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    for i in 0..5 {
        let key = format!("key-{i:02}");
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
                data: b"data",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,

                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    // Request fewer than available
    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 3,
            requested_max_keys: Some(3),
        })
        .unwrap();
    assert_eq!(result.objects.len(), 3);
    assert!(result.is_truncated);
    assert!(result.next_continuation_token.is_some());
}

#[test]
fn list_objects_no_delimiter_with_continuation() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    for i in 0..5 {
        let key = format!("key-{i:02}");
        test_helpers::put_object(
            &coord,
            &PutObjectRequest {
                encryption: WriteEncryptionRequest::none(),
                policy_context: PutObjectPolicyContext::default(),
                object_lock: ObjectLockState::default(),
                object: object_request_with_expected_owner("bucket", &key, test_requester(), None),
                data: b"data",
                metadata: &MetadataBlob::new(),
                system_metadata: &SystemMetadata::EMPTY,
                tags: None,
                cond: NO_WRITE,

                acl: NO_PUT_OBJECT_ACL.into(),
            },
        )
        .unwrap();
    }

    // First page
    let page1 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(page1.objects.len(), 2);
    assert!(page1.is_truncated);
    let token = page1.next_continuation_token.as_ref().unwrap();

    // Second page using continuation token
    let page2 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: Some(token),
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(page2.objects.len(), 2);
    assert!(page2.is_truncated);
    let token2 = page2.next_continuation_token.as_ref().unwrap();

    // Third page — should get remainder
    let page3 = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: Some(token2),
            max_keys: 2,
            requested_max_keys: Some(2),
        })
        .unwrap();
    assert_eq!(page3.objects.len(), 1);
    assert!(!page3.is_truncated);
    assert!(page3.next_continuation_token.is_none());
}

#[test]
fn list_objects_prefix_with_delimiter() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/2024/jan.jpg",
                test_requester(),
                None,
            ),
            data: b"j",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/2024/feb.jpg",
                test_requester(),
                None,
            ),
            data: b"f",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/2025/mar.jpg",
                test_requester(),
                None,
            ),
            data: b"m",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "photos/top.jpg",
                test_requester(),
                None,
            ),
            data: b"t",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // List with prefix "photos/" and delimiter "/"
    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: Some("photos/"),
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    // top.jpg is a direct child, 2024/ and 2025/ are common prefixes
    assert_eq!(result.objects.len(), 1);
    assert_eq!(result.objects[0].key, "photos/top.jpg");
    assert_eq!(result.common_prefixes.len(), 2);
    assert!(result.common_prefixes.contains(&"photos/2024/".to_string()));
    assert!(result.common_prefixes.contains(&"photos/2025/".to_string()));
    assert!(!result.is_truncated);
}

#[test]
fn list_objects_not_truncated_no_token() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner(
                "bucket",
                "only-one",
                test_requester(),
                None,
            ),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap();
    assert_eq!(result.objects.len(), 1);
    assert!(!result.is_truncated);
    assert!(result.next_continuation_token.is_none());
}

#[test]
fn list_objects_max_keys_zero() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key1", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 0,
            requested_max_keys: Some(0),
        })
        .unwrap();
    assert!(result.objects.is_empty());
    assert!(result.common_prefixes.is_empty());
    assert!(!result.is_truncated);
    assert!(result.next_continuation_token.is_none());
}

#[test]
fn list_objects_max_keys_zero_with_delimiter() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "a/1", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let result = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            prefix: None,
            delimiter: Some("/"),
            continuation_token: None,
            max_keys: 0,
            requested_max_keys: Some(0),
        })
        .unwrap();
    assert!(result.objects.is_empty());
    assert!(result.common_prefixes.is_empty());
    assert!(!result.is_truncated);
}

#[test]
fn list_objects_nonexistent_bucket_fails() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner("no-bucket", test_requester(), None),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn list_objects_nonexistent_bucket_for_non_owner_still_returns_bucket_not_found() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let err = coord
        .list_objects_v2(&ListObjectsV2Request {
            bucket: bucket_request_with_expected_owner(
                "no-bucket",
                test_helpers::requester("other-user"),
                None,
            ),
            prefix: None,
            delimiter: None,
            continuation_token: None,
            max_keys: 1000,
            requested_max_keys: Some(1000),
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn delete_objects_batch() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key1", test_requester(), None),
            data: b"data1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key2", test_requester(), None),
            data: b"data2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let entries = vec![
        DeleteEntry {
            key: trusted_object_key("key1"),
            version_id: None,
            cond: DeleteCondition::None,
        },
        DeleteEntry {
            key: trusted_object_key("key2"),
            version_id: None,
            cond: DeleteCondition::None,
        },
        // key3 doesn't exist — should still succeed (idempotent)
        DeleteEntry {
            key: trusted_object_key("key3"),
            version_id: None,
            cond: DeleteCondition::None,
        },
    ];

    let result = coord
        .delete_objects(&DeleteObjectsRequest {
            bucket: bucket_request_with_expected_owner("bucket", test_requester(), None),
            entries: &entries,
            bypass_governance: false,
        })
        .unwrap();
    assert_eq!(result.deleted.len(), 3);
    assert!(result.errors.is_empty());

    // Verify objects are actually gone
    assert!(coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key1",
                None,
                test_requester(),
                None
            ),
            cond: NO_READ,
        })
        .is_err());
    assert!(coord
        .get_object(&GetObjectRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key2",
                None,
                test_requester(),
                None
            ),
            cond: NO_READ,
        })
        .is_err());
}

#[test]
fn delete_objects_nonexistent_bucket() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    let entries = vec![DeleteEntry {
        key: trusted_object_key("key1"),
        version_id: None,
        cond: DeleteCondition::None,
    }];

    let err = coord
        .delete_objects(&DeleteObjectsRequest {
            bucket: bucket_request_with_expected_owner("no-bucket", test_requester(), None),
            entries: &entries,
            bypass_governance: false,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::BucketNotFound { .. }));
}

#[test]
fn max_object_size_constant() {
    // Verify the constant matches AWS S3 single PUT limit (5 GiB).
    assert_eq!(MAX_OBJECT_SIZE, 5 * 1024 * 1024 * 1024);
}

#[test]
fn max_parts_constant() {
    assert_eq!(MAX_MULTIPART_PARTS, 10_000);
}

#[test]
fn complete_multipart_too_many_parts() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let create = coord
        .create_multipart_upload(&CreateMultipartUploadRequest {
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            checksum: None,

            acl: NO_PUT_OBJECT_ACL.into(),
            encryption: WriteEncryptionRequest::none(),
            object_lock: ObjectLockState::default(),
            policy_context: PutObjectPolicyContext::default(),
        })
        .unwrap();

    // Build a part list with MAX_MULTIPART_PARTS + 1 entries.
    let parts: Vec<_> = (1..=MAX_MULTIPART_PARTS as u32 + 1)
        .map(|n| CompletePart {
            part_number: n,
            etag: "dummy".to_string(),
            checksum: None,
        })
        .collect();

    let err = coord
        .complete_multipart_upload(&CompleteMultipartUploadRequest {
            upload: multipart_object_request_with_expected_owner(
                "bucket",
                "key",
                &create.upload_id,
                test_requester(),
                None,
            ),
            parts: &parts,
            claimed_checksum: None,

            expected_object_size: None,

            cond: &WriteCondition::default(),

            sse_customer: None,
        })
        .unwrap_err();
    assert!(matches!(err, ServerError::CompleteMultipartTooManyParts));
}

// ── shard planning unit tests ──────────────────────────────────────

#[test]
fn compute_shard_size_exact_multiple() {
    // 100 bytes, k=4 → no padding needed → 25 per shard
    assert_eq!(compute_shard_size(100, 4), 25);
}

#[test]
fn compute_shard_size_needs_padding() {
    // 101 bytes, k=4 → pad to 104 → 26 per shard
    assert_eq!(compute_shard_size(101, 4), 26);
}

#[test]
fn compute_shard_size_small() {
    // 1 byte, k=4 → pad to 4 → 1 per shard
    assert_eq!(compute_shard_size(1, 4), 1);
}

#[test]
fn compute_shard_size_zero() {
    // 0 bytes, k=4 → 0 per shard
    assert_eq!(compute_shard_size(0, 4), 0);
}

#[test]
fn shards_for_byte_range_single_shard() {
    // shard_size=25, range [0,24] → shard 0
    assert_eq!(shards_for_byte_range(0, 24, 25, 4), vec![0]);
}

#[test]
fn shards_for_byte_range_spans_two() {
    // shard_size=25, range [20,30] → shards 0,1
    assert_eq!(shards_for_byte_range(20, 30, 25, 4), vec![0, 1]);
}

#[test]
fn shards_for_byte_range_all_shards() {
    // shard_size=25, range [0,99] → shards 0,1,2,3
    assert_eq!(shards_for_byte_range(0, 99, 25, 4), vec![0, 1, 2, 3]);
}

#[test]
fn shards_for_byte_range_last_shard_only() {
    // shard_size=25, range [75,99] → shard 3
    assert_eq!(shards_for_byte_range(75, 99, 25, 4), vec![3]);
}

#[test]
fn shards_for_byte_range_clamped_to_k() {
    // end falls past last shard → clamp to k-1
    assert_eq!(shards_for_byte_range(75, 200, 25, 4), vec![3]);
}

#[test]
fn shards_for_byte_range_zero_shard_size() {
    let empty: Vec<usize> = vec![];
    assert_eq!(shards_for_byte_range(0, 10, 0, 4), empty);
}

// ── range GET tests ────────────────────────────────────────────────

#[test]
fn get_object_range_basic() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"Hello, World!",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // bytes=0-4 → "Hello"
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 0, end: 4 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"Hello");
    assert_eq!(
        result.range,
        crate::range::ResolvedRange::Bytes { start: 0, end: 4 }
    );
    assert_eq!(result.size, 13);
}

#[test]
fn get_object_range_holds_payload_lease_on_selected_shard_nodes() {
    let tmp = test_util::tempdir();
    let storage_cluster = open_test_storage_cluster_with_ec_shape(
        tmp.path(),
        &[0, 1, 2, 3],
        storage::EcShape { k: 2, m: 1 },
    );
    let coord = setup_direct_coordinator_with_storage_cluster(Arc::clone(&storage_cluster));
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    let bucket = trusted_bucket_name("bucket");
    let key = trusted_object_key("key");
    let data = b"read handles should only pin selected shard owners";
    let put = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data,
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let payload_snapshot = storage_cluster
        .test_capture_object_payload(&bucket, &key, put.version_id)
        .unwrap();
    assert_eq!(payload_snapshot.segment_count(), 1);
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range { start: 0, end: 4 },
            cond: NO_READ,
        })
        .unwrap();
    assert!(
        storage::test_support::object_payload_snapshot_has_exact_shard_owner_leases(
            &storage_cluster,
            &payload_snapshot,
        )
        .unwrap(),
        "range read should hold payload leases only on selected shard-owner nodes"
    );
    assert_eq!(result.body.read_all().unwrap(), b"read ");
    assert!(
        storage::test_support::object_payload_snapshot_has_no_leases(
            &storage_cluster,
            &payload_snapshot,
        )
        .unwrap(),
        "read handle drop should release selected shard-owner payload leases"
    );
}

#[test]
fn get_object_range_suffix() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"Hello, World!",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // bytes=-6 → "World!"  (last 6 bytes)
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Suffix { length: 6 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"World!");
    assert_eq!(
        result.range,
        crate::range::ResolvedRange::Bytes { start: 7, end: 12 }
    );
}

#[test]
fn get_object_range_from_start() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"Hello, World!",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // bytes=7- → "World!"
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::FromStart { start: 7 },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"World!");
}

#[test]
fn get_object_range_unsatisfiable() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"Hello",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // bytes=100- → unsatisfiable
    let err = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::FromStart { start: 100 },
            cond: NO_READ,
        })
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::InvalidRange { total_size: 5, .. }
    ));
}

#[test]
fn get_object_range_clamps_end() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());

    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"Hello",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    // bytes=0-99999 on 5-byte object → clamp to 0-4
    let result = coord
        .get_object_range(&GetObjectRangeRequest {
            sse_customer: None,
            object: object_version_request_with_expected_owner(
                "bucket",
                "key",
                None,
                test_requester(),
                None,
            ),
            range: ByteRange::Range {
                start: 0,
                end: 99999,
            },
            cond: NO_READ,
        })
        .unwrap();
    assert_eq!(result.body.read_all().unwrap(), b"Hello");
    assert_eq!(
        result.range,
        crate::range::ResolvedRange::Bytes { start: 0, end: 4 }
    );
}

// ── Conditional request integration tests ────────────────────────

#[test]
fn put_if_none_match_star_creates() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let cond = WriteCondition::IfNoneMatchStar;
    let result = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "new-key", test_requester(), None),
            data: b"data",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &cond,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    assert!(!result.etag.is_empty());
}

#[test]
fn put_if_none_match_star_rejects_overwrite() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let cond = WriteCondition::IfNoneMatchStar;
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &cond,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert!(matches!(err, ServerError::PreconditionFailed { .. }));
}

#[test]
fn put_if_match_updates() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let r1 = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    let cond = WriteCondition::IfMatch(SpecificEtag::new(r1.etag.clone()).unwrap());
    let r2 = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &cond,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    assert_ne!(r1.etag, r2.etag);

    let obj = coord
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
    assert_eq!(obj.body.read_all().unwrap(), b"v2");
}

#[test]
fn put_if_match_stale_etag_rejected() {
    let tmp = test_util::tempdir();
    let coord = setup_coordinator(tmp.path());
    coord
        .create_bucket_for_owner("default-owner", "bucket", false)
        .unwrap();

    let r1 = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v1",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();
    // Overwrite so etag changes
    test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v2",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: NO_WRITE,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap();

    let cond = WriteCondition::IfMatch(SpecificEtag::new(r1.etag).unwrap());
    let err = test_helpers::put_object(
        &coord,
        &PutObjectRequest {
            encryption: WriteEncryptionRequest::none(),
            policy_context: PutObjectPolicyContext::default(),
            object_lock: ObjectLockState::default(),
            object: object_request_with_expected_owner("bucket", "key", test_requester(), None),
            data: b"v3",
            metadata: &MetadataBlob::new(),
            system_metadata: &SystemMetadata::EMPTY,
            tags: None,
            cond: &cond,

            acl: NO_PUT_OBJECT_ACL.into(),
        },
    )
    .unwrap_err();
    assert!(matches!(err, ServerError::PreconditionFailed { .. }));
}
