// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#![cfg(feature = "test-hooks")]

use storage::test_support::{TestRetainedUploadPartBody, TestRetainedUploadPartCohort};
use storage::{
    BucketName, BucketSnapshotLoadFailureKind, MultipartManagementFailureKind, ObjectEncryption,
    ObjectKey, OwnerIdentity, SseS3ObjectState,
};

#[test]
fn retained_upload_part_cohort_worker_body_is_send_and_linear() {
    fn send_and_owned<T: Send + 'static>() {}
    send_and_owned::<TestRetainedUploadPartBody>();

    trait NotClone<A> {
        fn check() {}
    }
    impl<T: ?Sized> NotClone<()> for T {}
    impl<T: Clone> NotClone<u8> for T {}
    let _ = <TestRetainedUploadPartBody as NotClone<_>>::check;
}

#[test]
fn retained_upload_part_cohort_is_owned_and_reachable_from_a_downstream_crate() {
    let dir = test_util::tempdir();
    let cohort = TestRetainedUploadPartCohort::start(dir.path()).unwrap();
    assert!(TestRetainedUploadPartCohort::start(dir.path()).is_err());
    let sockets = [0, 1, 2].map(|id| dir.path().join("retained-part").join(format!("{id}.sock")));
    assert!(sockets.iter().all(|socket| socket.exists()));
    {
        let admission = cohort.route_handle().admit_current_route().unwrap();
        let bucket = BucketName::try_from("retained-upload-part-fixture-bucket").unwrap();
        let route = admission.active_bucket_route(&bucket).unwrap();
        let error = route.head_bucket_info().unwrap_err();
        assert_eq!(
            error.kind(),
            &BucketSnapshotLoadFailureKind::BucketNotFound { name: bucket }
        );
    }
    drop(cohort);
    assert!(sockets.iter().all(|socket| !socket.exists()));
}

#[test]
fn retained_upload_part_cohort_provisions_an_authenticated_upload_subject() {
    let dir = test_util::tempdir();
    let bucket = BucketName::try_from("retained-upload-part-fixture-bucket").unwrap();
    let key = ObjectKey::new("fixture-key").unwrap();
    let owner = OwnerIdentity::from_principal("fixture-upload-owner");
    // This test only loads metadata; no payload encryption uses this DEK.
    let encryption = ObjectEncryption::SseS3(SseS3ObjectState::new(1, [1; 12], [2; 48], [3; 6]));
    let (cohort, upload) = TestRetainedUploadPartCohort::start_with_upload(
        dir.path(),
        &bucket,
        &key,
        owner.clone(),
        encryption,
    )
    .unwrap();
    let admission = cohort.route_handle().admit_current_route().unwrap();
    let bucket_info = admission
        .active_bucket_route(&bucket)
        .unwrap()
        .head_bucket_info()
        .unwrap();
    assert_eq!(bucket_info.owner_principal, owner.principal);
    let upload_id_authority = bucket_info.multipart_upload_id_authority();
    assert!(upload_id_authority.authenticates(&bucket, &key, &upload));
    assert!(upload_id_authority.was_issued_for_principal(&upload, &owner.principal));
    admission
        .active_multipart_object_route(&bucket, &key)
        .unwrap()
        .require_in_progress_multipart_upload(&upload)
        .unwrap();
    let wrong = ObjectKey::new("wrong-key").unwrap();
    let error = admission
        .active_multipart_object_route(&bucket, &wrong)
        .unwrap()
        .require_in_progress_multipart_upload(&upload)
        .unwrap_err();
    assert_eq!(error.kind(), MultipartManagementFailureKind::NoSuchUpload);
}
