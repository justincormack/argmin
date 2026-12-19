// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    AccessControlPolicy, Grant, Grantee, ObjectCannedAcl, ObjectOwnership, Owner,
    OwnershipControls, OwnershipControlsRule, Permission, Type,
};
use aws_sdk_s3::Client;
use s3_tests::{
    create_public_write_bucket, delete_all_and_bucket, disable_bucket_public_access_block,
    err_status, send_signed_request, unique_bucket, CTX,
};
use std::time::Duration;

const AUTHENTICATED_USERS_GROUP_URI: &str =
    "http://acs.amazonaws.com/groups/global/AuthenticatedUsers";
const AWS_EXEC_READ_CANONICAL_ID: &str =
    "6aa5a366c34c1cbe25dc49211496e913e0351eb0e8c37aa3477e40942ec6b97c";

/// Create a bucket, returning its name. Tests are responsible for cleanup.
async fn setup_bucket() -> String {
    let client = CTX.client();
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();
    bucket
}

async fn set_object_writer_ownership(bucket: &str) {
    let rule = OwnershipControlsRule::builder()
        .object_ownership(ObjectOwnership::ObjectWriter)
        .build()
        .unwrap();
    let controls = OwnershipControls::builder().rules(rule).build().unwrap();
    CTX.client()
        .put_bucket_ownership_controls()
        .bucket(bucket)
        .ownership_controls(controls)
        .send()
        .await
        .unwrap();
}

async fn setup_acl_enabled_bucket() -> String {
    let client = CTX.client();
    let bucket = setup_bucket().await;
    disable_bucket_public_access_block(client, &bucket).await;
    set_object_writer_ownership(&bucket).await;
    client
        .get_public_access_block()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    client
        .get_bucket_ownership_controls()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    bucket
}

async fn canonical_owner_id(client: &Client) -> String {
    let bucket = unique_bucket();
    s3_tests::create_bucket(client, &bucket).await.unwrap();
    let owner_id = client
        .get_bucket_acl()
        .bucket(&bucket)
        .send()
        .await
        .unwrap()
        .owner()
        .and_then(|owner| owner.id())
        .expect("expected owner ID in GetBucketAcl")
        .to_string();
    s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
    owner_id
}

fn canonical_user_grant(canonical_user_id: &str, permission: Permission) -> Grant {
    Grant::builder()
        .grantee(
            Grantee::builder()
                .id(canonical_user_id)
                .r#type(Type::CanonicalUser)
                .build()
                .expect("canonical grantee"),
        )
        .permission(permission)
        .build()
}

fn access_control_policy(owner_id: &str, grants: Vec<Grant>) -> AccessControlPolicy {
    AccessControlPolicy::builder()
        .owner(Owner::builder().id(owner_id).build())
        .set_grants(Some(grants))
        .build()
}

fn has_grant(
    grants: &[Grant],
    permission: Permission,
    canonical_user_id: Option<&str>,
    uri: Option<&str>,
) -> bool {
    grants.iter().any(|grant| {
        grant.permission() == Some(&permission)
            && grant
                .grantee()
                .is_some_and(|grantee| grantee.id() == canonical_user_id && grantee.uri() == uri)
    })
}

fn assert_exact_grants(
    grants: &[Grant],
    expected: &[(Permission, Option<&str>, Option<&str>)],
    context: &str,
) {
    assert_eq!(
        grants.len(),
        expected.len(),
        "unexpected grant count for {context}: {grants:?}"
    );
    for (permission, canonical_user_id, uri) in expected {
        assert!(
            has_grant(grants, permission.clone(), *canonical_user_id, *uri),
            "missing grant {permission:?} id={canonical_user_id:?} uri={uri:?} for {context}: {grants:?}"
        );
    }
}

async fn object_owner_id(client: &Client, bucket: &str, key: &str) -> String {
    client
        .get_object_acl()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap()
        .owner()
        .and_then(|owner| owner.id())
        .expect("expected owner ID in GetObjectAcl")
        .to_string()
}

async fn bucket_owner_id(client: &Client, bucket: &str) -> String {
    client
        .get_bucket_acl()
        .bucket(bucket)
        .send()
        .await
        .unwrap()
        .owner()
        .and_then(|owner| owner.id())
        .expect("expected owner ID in GetBucketAcl")
        .to_string()
}

async fn run_object_header_acl_grants_case(key: &str, body: Vec<u8>) {
    let client = CTX.client();
    let alt_client = CTX.alt_client();

    let bucket = setup_bucket().await;
    set_object_writer_ownership(&bucket).await;
    let alt_owner_id = canonical_owner_id(alt_client).await;

    client
        .put_object()
        .bucket(&bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .customize()
        .mutate_request({
            let alt_owner_id = alt_owner_id.clone();
            move |req| {
                req.headers_mut().insert(
                    "x-amz-grant-read",
                    format!("id=\"{}\"", alt_owner_id.clone()),
                );
                req.headers_mut().insert(
                    "x-amz-grant-read-acp",
                    format!("id=\"{}\"", alt_owner_id.clone()),
                );
                req.headers_mut().insert(
                    "x-amz-grant-write-acp",
                    format!("id=\"{}\"", alt_owner_id.clone()),
                );
                req.headers_mut().insert(
                    "x-amz-grant-full-control",
                    format!("id=\"{}\"", alt_owner_id.clone()),
                );
            }
        })
        .send()
        .await
        .unwrap();

    let acl = client
        .get_object_acl()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    let grants = acl.grants();
    assert!(has_grant(
        grants,
        Permission::Read,
        Some(&alt_owner_id),
        None
    ));
    assert!(has_grant(
        grants,
        Permission::ReadAcp,
        Some(&alt_owner_id),
        None
    ));
    assert!(has_grant(
        grants,
        Permission::WriteAcp,
        Some(&alt_owner_id),
        None
    ));
    assert!(has_grant(
        grants,
        Permission::FullControl,
        Some(&alt_owner_id),
        None
    ));
    let owner_id = acl
        .owner()
        .and_then(|owner| owner.id())
        .expect("expected owner ID in GetObjectAcl")
        .to_string();
    assert_eq!(
        grants.len(),
        4,
        "expected exact explicit grants without implicit owner FULL_CONTROL, got {grants:?}"
    );
    assert!(
        !has_grant(grants, Permission::FullControl, Some(&owner_id), None),
        "did not expect implicit owner FULL_CONTROL grant in {grants:?}"
    );

    let read = alt_get_object_eventually(&bucket, key).await;
    let read_body = read.body.collect().await.unwrap().into_bytes();
    assert_eq!(&read_body[..], body.as_slice());

    alt_client
        .get_object_acl()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap();

    alt_client
        .put_object_acl()
        .bucket(&bucket)
        .key(key)
        .access_control_policy(access_control_policy(
            &owner_id,
            vec![
                canonical_user_grant(&owner_id, Permission::FullControl),
                canonical_user_grant(&alt_owner_id, Permission::Read),
                canonical_user_grant(&alt_owner_id, Permission::ReadAcp),
                canonical_user_grant(&alt_owner_id, Permission::WriteAcp),
                canonical_user_grant(&alt_owner_id, Permission::FullControl),
            ],
        ))
        .send()
        .await
        .unwrap();

    client
        .delete_object()
        .bucket(&bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    s3_tests::delete_bucket_retrying_operation_aborted(client, &bucket).await;
}

async fn alt_get_object_eventually(
    bucket: &str,
    key: &str,
) -> aws_sdk_s3::operation::get_object::GetObjectOutput {
    const MAX_ATTEMPTS: usize = 10;

    for attempt in 0..MAX_ATTEMPTS {
        match CTX
            .alt_client()
            .get_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
        {
            Ok(output) => return output,
            Err(_) if attempt + 1 < MAX_ATTEMPTS => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(err) => panic!("alternate GetObject failed unexpectedly: {err:?}"),
        }
    }

    unreachable!()
}

async fn assert_alt_get_object_allowed(bucket: &str, key: &str, expected_body: &[u8]) {
    let get = CTX
        .alt_client()
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap();
    let body = get.body.collect().await.unwrap().into_bytes();
    assert_eq!(body.as_ref(), expected_body);
}

async fn assert_alt_get_object_denied(bucket: &str, key: &str) {
    let result = CTX
        .alt_client()
        .get_object()
        .bucket(bucket)
        .key(key)
        .send()
        .await;
    assert_eq!(err_status(&result), 403);
}

async fn assert_alt_get_object_acl_allowed(bucket: &str, key: &str) {
    CTX.alt_client()
        .get_object_acl()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .unwrap();
}

async fn assert_alt_get_object_acl_denied(bucket: &str, key: &str) {
    let result = CTX
        .alt_client()
        .get_object_acl()
        .bucket(bucket)
        .key(key)
        .send()
        .await;
    assert_eq!(err_status(&result), 403);
}

async fn assert_alt_put_object_acl_allowed(
    bucket: &str,
    key: &str,
    owner_id: &str,
    alt_owner_id: &str,
    alt_permission: Permission,
) {
    CTX.alt_client()
        .put_object_acl()
        .bucket(bucket)
        .key(key)
        .access_control_policy(access_control_policy(
            owner_id,
            vec![
                canonical_user_grant(owner_id, Permission::FullControl),
                canonical_user_grant(alt_owner_id, alt_permission),
            ],
        ))
        .send()
        .await
        .unwrap();
}

async fn assert_alt_put_object_acl_denied(bucket: &str, key: &str) {
    let result = CTX
        .alt_client()
        .put_object_acl()
        .bucket(bucket)
        .key(key)
        .acl(ObjectCannedAcl::Private)
        .send()
        .await;
    assert_eq!(err_status(&result), 403);
}

async fn setup_object_with_alt_acl_grant(permission: Permission) -> (String, String, String) {
    let client = CTX.client();
    let alt_client = CTX.alt_client();
    let bucket = setup_acl_enabled_bucket().await;

    client
        .put_object()
        .bucket(&bucket)
        .key("foo")
        .body(ByteStream::from_static(b"bar"))
        .send()
        .await
        .unwrap();

    let owner_id = object_owner_id(client, &bucket, "foo").await;
    let alt_owner_id = canonical_owner_id(alt_client).await;
    client
        .put_object_acl()
        .bucket(&bucket)
        .key("foo")
        .access_control_policy(access_control_policy(
            &owner_id,
            vec![
                canonical_user_grant(&owner_id, Permission::FullControl),
                canonical_user_grant(&alt_owner_id, permission),
            ],
        ))
        .send()
        .await
        .unwrap();

    (bucket, owner_id, alt_owner_id)
}

async fn run_object_acl_canonical_user_permission_case(
    permission: Permission,
    expect_get_object: bool,
    expect_get_object_acl: bool,
    expect_put_object_acl: bool,
) {
    let client = CTX.client();
    let (bucket, owner_id, alt_owner_id) =
        setup_object_with_alt_acl_grant(permission.clone()).await;

    let acl = client
        .get_object_acl()
        .bucket(&bucket)
        .key("foo")
        .send()
        .await
        .unwrap();
    assert_exact_grants(
        acl.grants(),
        &[
            (Permission::FullControl, Some(owner_id.as_str()), None),
            (permission.clone(), Some(alt_owner_id.as_str()), None),
        ],
        "object ACL canonical-user grant matrix setup",
    );

    if expect_get_object {
        assert_alt_get_object_allowed(&bucket, "foo", b"bar").await;
    } else {
        assert_alt_get_object_denied(&bucket, "foo").await;
    }

    if expect_get_object_acl {
        assert_alt_get_object_acl_allowed(&bucket, "foo").await;
    } else {
        assert_alt_get_object_acl_denied(&bucket, "foo").await;
    }

    if expect_put_object_acl {
        assert_alt_put_object_acl_allowed(&bucket, "foo", &owner_id, &alt_owner_id, permission)
            .await;
    } else {
        assert_alt_put_object_acl_denied(&bucket, "foo").await;
    }

    delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
}

#[test]
fn test_object_acl_default() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected owner ID in GetObjectAcl")
            .to_string();
        assert_exact_grants(
            acl.grants(),
            &[(Permission::FullControl, Some(owner_id.as_str()), None)],
            "default object ACL",
        );

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_canned_private_round_trip() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_bucket().await;
        set_object_writer_ownership(&bucket).await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .acl(ObjectCannedAcl::Private)
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected owner ID in GetObjectAcl")
            .to_string();
        assert_exact_grants(
            acl.grants(),
            &[(Permission::FullControl, Some(owner_id.as_str()), None)],
            "private object ACL via PutObjectAcl",
        );

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_object_acl_canned_aws_exec_read_during_create() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .acl(ObjectCannedAcl::AwsExecRead)
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected owner ID in GetObjectAcl")
            .to_string();
        assert_exact_grants(
            acl.grants(),
            &[
                (Permission::Read, Some(AWS_EXEC_READ_CANONICAL_ID), None),
                (Permission::FullControl, Some(owner_id.as_str()), None),
            ],
            "aws-exec-read object ACL during create",
        );

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_canned_bucket_owner_read_round_trip() {
    s3_tests::run(async {
        let client = CTX.client();
        let alt_client = CTX.alt_client();
        let bucket = create_public_write_bucket(client).await;

        alt_client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        alt_client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .acl(ObjectCannedAcl::BucketOwnerRead)
            .send()
            .await
            .unwrap();

        let acl = alt_client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let alt_owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected object owner ID in GetObjectAcl")
            .to_string();
        let bucket_owner_id = bucket_owner_id(client, &bucket).await;
        assert_exact_grants(
            acl.grants(),
            &[
                (Permission::FullControl, Some(alt_owner_id.as_str()), None),
                (Permission::Read, Some(bucket_owner_id.as_str()), None),
            ],
            "bucket-owner-read object ACL via PutObjectAcl",
        );

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_canned_aws_exec_read_round_trip() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .acl(ObjectCannedAcl::AwsExecRead)
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected owner ID in GetObjectAcl")
            .to_string();
        assert_exact_grants(
            acl.grants(),
            &[
                (Permission::Read, Some(AWS_EXEC_READ_CANONICAL_ID), None),
                (Permission::FullControl, Some(owner_id.as_str()), None),
            ],
            "aws-exec-read object ACL via PutObjectAcl",
        );

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_canned_bucket_owner_full_control_round_trip() {
    s3_tests::run(async {
        let client = CTX.client();
        let alt_client = CTX.alt_client();
        let bucket = create_public_write_bucket(client).await;

        alt_client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        alt_client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .acl(ObjectCannedAcl::BucketOwnerFullControl)
            .send()
            .await
            .unwrap();

        let acl = alt_client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let alt_owner_id = acl
            .owner()
            .and_then(|owner| owner.id())
            .expect("expected object owner ID in GetObjectAcl")
            .to_string();
        let bucket_owner_id = bucket_owner_id(client, &bucket).await;
        assert_exact_grants(
            acl.grants(),
            &[
                (Permission::FullControl, Some(alt_owner_id.as_str()), None),
                (
                    Permission::FullControl,
                    Some(bucket_owner_id.as_str()),
                    None,
                ),
            ],
            "bucket-owner-full-control object ACL via PutObjectAcl",
        );

        client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_full_control_verify_attributes() {
    s3_tests::run(async {
        let client = CTX.client();
        let alt_client = CTX.alt_client();
        let bucket = setup_bucket().await;
        set_object_writer_ownership(&bucket).await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let owner_id = object_owner_id(client, &bucket, "foo").await;
        let alt_owner_id = canonical_owner_id(alt_client).await;
        client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .access_control_policy(access_control_policy(
                &owner_id,
                vec![
                    canonical_user_grant(&owner_id, Permission::FullControl),
                    canonical_user_grant(&alt_owner_id, Permission::FullControl),
                ],
            ))
            .send()
            .await
            .unwrap();

        let acl = alt_client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        assert_exact_grants(
            acl.grants(),
            &[
                (Permission::FullControl, Some(owner_id.as_str()), None),
                (Permission::FullControl, Some(alt_owner_id.as_str()), None),
            ],
            "cross-account FULL_CONTROL object ACL",
        );

        let get = alt_client
            .get_object()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        let body = get.body.collect().await.unwrap().into_bytes();
        assert_eq!(body.as_ref(), b"bar");

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_object_header_acl_grants() {
    s3_tests::run(async {
        run_object_header_acl_grants_case("testobj", b"header-acl".to_vec()).await;
    });
}

#[test]
fn test_object_header_acl_grants_streaming_put() {
    s3_tests::run(async {
        let body = vec![0x5Au8; server_core::coordinator::INTERNAL_SEGMENT_SIZE + 1];
        run_object_header_acl_grants_case("streaming-testobj", body).await;
    });
}

#[test]
fn test_put_object_grant_write_header_persists_write_grant() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;
        let owner_id = canonical_owner_id(client).await;
        let key = "grant-write-header";
        let grant_write_owner_id = owner_id.clone();

        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"grant-write-header"))
            .customize()
            .mutate_request(move |req| {
                req.headers_mut().insert(
                    "x-amz-grant-write",
                    format!("id=\"{grant_write_owner_id}\""),
                );
            })
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert!(
            has_grant(acl.grants(), Permission::Write, Some(&owner_id), None),
            "expected WRITE grant for object owner, got {:?}",
            acl.grants()
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_grant_write_header_persists_write_grant() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;
        let key = "put-object-acl-grant-write";

        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"put-object-acl-grant-write"))
            .send()
            .await
            .unwrap();

        let owner_id = object_owner_id(client, &bucket, key).await;
        let grant_write_owner_id = owner_id.clone();
        client
            .put_object_acl()
            .bucket(&bucket)
            .key(key)
            .customize()
            .mutate_request(move |req| {
                req.headers_mut().insert(
                    "x-amz-grant-write",
                    format!("id=\"{grant_write_owner_id}\""),
                );
            })
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert!(
            has_grant(acl.grants(), Permission::Write, Some(&owner_id), None),
            "expected WRITE grant for object owner, got {:?}",
            acl.grants()
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_grant_write_xml_persists_write_grant() {
    s3_tests::run(async {
        let client = CTX.client();
        let alt_client = CTX.alt_client();
        let bucket = setup_acl_enabled_bucket().await;
        let key = "put-object-acl-grant-write-xml";

        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"put-object-acl-grant-write-xml"))
            .send()
            .await
            .unwrap();

        let owner_id = object_owner_id(client, &bucket, key).await;
        let alt_owner_id = canonical_owner_id(alt_client).await;
        client
            .put_object_acl()
            .bucket(&bucket)
            .key(key)
            .access_control_policy(access_control_policy(
                &owner_id,
                vec![canonical_user_grant(&alt_owner_id, Permission::Write)],
            ))
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
        assert!(
            has_grant(acl.grants(), Permission::Write, Some(&alt_owner_id), None),
            "expected WRITE grant for alternate canonical user, got {:?}",
            acl.grants()
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_copy_object_grant_write_header_persists_write_grant() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;
        let owner_id = canonical_owner_id(client).await;
        let grant_write_owner_id = owner_id.clone();

        client
            .put_object()
            .bucket(&bucket)
            .key("src")
            .body(ByteStream::from_static(b"copy-source"))
            .send()
            .await
            .unwrap();

        client
            .copy_object()
            .bucket(&bucket)
            .key("dst")
            .copy_source(format!("{bucket}/src"))
            .customize()
            .mutate_request(move |req| {
                req.headers_mut().insert(
                    "x-amz-grant-write",
                    format!("id=\"{grant_write_owner_id}\""),
                );
            })
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("dst")
            .send()
            .await
            .unwrap();
        assert!(
            has_grant(acl.grants(), Permission::Write, Some(&owner_id), None),
            "expected WRITE grant for object owner, got {:?}",
            acl.grants()
        );

        delete_all_and_bucket(client, &bucket, &["src".to_string(), "dst".to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_rejects_canned_acl_with_explicit_grant_headers() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket = setup_acl_enabled_bucket().await;
        let key = "put-object-acl-conflict";

        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from_static(b"data"))
            .send()
            .await
            .unwrap();

        let url = format!("{}/{bucket}/{key}?acl", CTX.endpoint());
        let response = send_signed_request(
            "PUT",
            &url,
            b"",
            vec![
                ("x-amz-acl".to_string(), "private".to_string()),
                (
                    "x-amz-grant-read".to_string(),
                    format!("uri=\"{AUTHENTICATED_USERS_GROUP_URI}\""),
                ),
            ],
        );

        assert_eq!(response.status, 400, "unexpected body: {}", response.body);
        assert!(
            response.body.contains("<Code>InvalidRequest</Code>"),
            "unexpected body: {}",
            response.body
        );
        assert!(
            response
                .body
                .contains("Specifying both Canned ACLs and Header Grants is not allowed"),
            "unexpected body: {}",
            response.body
        );

        delete_all_and_bucket(client, &bucket, &[key.to_string()]).await;
    });
}

#[test]
fn test_put_object_acl_explicit_grants_do_not_add_owner_full_control() {
    s3_tests::run(async {
        let client = CTX.client();
        let alt_client = CTX.alt_client();
        let bucket = setup_acl_enabled_bucket().await;

        client
            .put_object()
            .bucket(&bucket)
            .key("foo")
            .body(ByteStream::from_static(b"bar"))
            .send()
            .await
            .unwrap();

        let owner_id = object_owner_id(client, &bucket, "foo").await;
        let alt_owner_id = canonical_owner_id(alt_client).await;
        client
            .put_object_acl()
            .bucket(&bucket)
            .key("foo")
            .access_control_policy(access_control_policy(
                &owner_id,
                vec![canonical_user_grant(&alt_owner_id, Permission::FullControl)],
            ))
            .send()
            .await
            .unwrap();

        let acl = client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();
        assert_exact_grants(
            acl.grants(),
            &[(Permission::FullControl, Some(alt_owner_id.as_str()), None)],
            "explicit PutObjectAcl grant without implicit owner FULL_CONTROL",
        );

        alt_client
            .get_object_acl()
            .bucket(&bucket)
            .key("foo")
            .send()
            .await
            .unwrap();

        delete_all_and_bucket(client, &bucket, &["foo".to_string()]).await;
    });
}

#[test]
fn test_object_acl_grant_canonical_user_read() {
    s3_tests::run(async {
        run_object_acl_canonical_user_permission_case(Permission::Read, true, false, false).await;
    });
}

#[test]
fn test_object_acl_grant_canonical_user_read_acp() {
    s3_tests::run(async {
        run_object_acl_canonical_user_permission_case(Permission::ReadAcp, false, true, false)
            .await;
    });
}

#[test]
fn test_object_acl_grant_canonical_user_write_acp() {
    s3_tests::run(async {
        run_object_acl_canonical_user_permission_case(Permission::WriteAcp, false, false, true)
            .await;
    });
}

#[test]
fn test_object_acl_grant_canonical_user_full_control() {
    s3_tests::run(async {
        run_object_acl_canonical_user_permission_case(Permission::FullControl, true, true, true)
            .await;
    });
}

#[test]
fn test_put_acl_rejections_and_precedence_preserve_existing_object() {
    use s3_tests::shape::{assert_shape, error_response_headers, shape};
    s3_tests::run(async {
        let bucket = setup_bucket().await;
        let owner = bucket_owner_id(CTX.client(), &bucket).await;
        let full = format!(r#"id="{owner}""#);
        let unknown = "f".repeat(64);
        let unknown_grant = format!("id={unknown}");
        let read = "x-amz-grant-read";
        let grant = ("x-amz-grant-full-control", full.as_str());
        let bad = (read, "invalid");
        let acl = ("x-amz-acl", "invalid");
        let encryption = ("x-amz-server-side-encryption", "invalid");
        let put = |headers: &[(&str, &str)]| {
            s3_tests::raw_object_with("PUT", &bucket, "key", b"replacement", headers)
        };
        let original = s3_tests::raw_object_with("PUT", &bucket, "key", b"original", &[grant]);
        let error = |code: &str, message: &str, detail: &str| {
            format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message>{detail}<RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
        )
        };
        let argument = |message: &str, name: &str, value: &str| {
            error(
                "InvalidArgument",
                message,
                &format!(
                    "<ArgumentName>{name}</ArgumentName><ArgumentValue>{value}</ArgumentValue>"
                ),
            )
        };
        let unsupported = error(
            "AccessControlListNotSupported",
            "The bucket does not allow ACLs",
            "",
        );
        let cases = [
            (
                "invalid canned",
                put(&[acl, encryption]),
                400,
                argument("", "x-amz-acl", "invalid"),
            ),
            (
                "mixed",
                put(&[acl, bad, encryption]),
                400,
                error(
                    "InvalidRequest",
                    "Specifying both Canned ACLs and Header Grants is not allowed",
                    "",
                ),
            ),
            (
                "tag before mixed",
                put(&[acl, bad, ("x-amz-tagging", "a=%23")]),
                400,
                error(
                    "InvalidTag",
                    "The TagValue you have provided is invalid",
                    "<TagKey>a</TagKey><TagValue>#</TagValue>",
                ),
            ),
            (
                "permission order",
                put(&[
                    ("x-amz-grant-read-acp", "bad"),
                    ("x-amz-grant-full-control", "id=x"),
                ]),
                400,
                argument(
                    "Argument format not recognized",
                    "x-amz-grant-full-control",
                    "id=x",
                ),
            ),
            (
                "second field",
                put(&[(read, &full), (read, "bad=\"a&b\"")]),
                400,
                argument("Argument format not recognized", read, "bad=\"a&amp;b\""),
            ),
            (
                "empty field",
                put(&[(read, ""), ("x-amz-grant-write", "bad")]),
                400,
                argument("Argument format not recognized", read, ""),
            ),
            (
                "unknown id",
                put(&[(read, &unknown_grant)]),
                400,
                argument("Invalid id", "id", &unknown),
            ),
            (
                "quoted id",
                put(&[(read, r#"ID=" a,b ", bad"#)]),
                400,
                argument("Invalid id", "id", " a,b "),
            ),
            (
                "unknown group",
                put(&[(read, "uri=bad")]),
                400,
                argument("Invalid group uri", "uri", "bad"),
            ),
            (
                "email",
                put(&[(read, "emailAddress=user@example.invalid"), encryption]),
                405,
                error(
                    "MethodNotAllowed",
                    "The specified method is not allowed against this resource.",
                    "<Method>PUT</Method><ResourceType>ACL</ResourceType>",
                ),
            ),
            (
                "anonymous canonical ID",
                put(&[(read, "id=65a011a29cdf8ec533ec3d1ccaae921c")]),
                400,
                unsupported.clone(),
            ),
            (
                "other short ID",
                put(&[(read, "id=0123456789abcdef0123456789abcdef")]),
                400,
                argument("Invalid id", "id", "0123456789abcdef0123456789abcdef"),
            ),
            (
                "repeated full control",
                put(&[grant, grant]),
                400,
                unsupported.clone(),
            ),
            (
                "log delivery requires ACLs",
                put(&[("x-amz-acl", "log-delivery-write")]),
                400,
                unsupported,
            ),
        ];
        let readback = s3_tests::raw_object("GET", &bucket, "key");
        delete_all_and_bucket(CTX.client(), &bucket, &["key".into()]).await;
        assert_eq!(original.status, 200);
        for (label, response, status, body) in cases {
            assert_shape(
                label,
                &response,
                &shape()
                    .status(status)
                    .headers(error_response_headers())
                    .body(body),
            );
        }
        assert_eq!(readback.status, 200);
        assert_eq!(readback.body, "original");
    });
}

#[test]
fn test_put_acl_log_delivery_and_repeated_grant_fields() {
    s3_tests::run(async {
        const LOG: &str = "http://acs.amazonaws.com/groups/s3/LogDelivery";
        let client = CTX.client();
        let bucket =
            s3_tests::create_bucket_with_ownership(client, ObjectOwnership::ObjectWriter).await;
        let owner = bucket_owner_id(client, &bucket).await;
        let id = format!("id={owner}");
        let uri = format!(r#"uri="{LOG}""#);
        let read = "x-amz-grant-read";
        let full = "x-amz-grant-full-control";
        let repeated = format!("{id}, {id}");
        let mut results = Vec::new();
        for headers in [
            vec![("x-amz-acl", "log-delivery-write"), ("x-amz-acl", "bad")],
            vec![("x-amz-acl", ""), (read, id.as_str()), (read, uri.as_str())],
            vec![(full, repeated.as_str())],
            vec![(full, id.as_str()), (full, id.as_str())],
            vec![("x-amz-acl", "private"), (read, "")],
        ] {
            let put = s3_tests::raw_object_with("PUT", &bucket, "key", b"acl", &headers);
            let acl = client
                .get_object_acl()
                .bucket(&bucket)
                .key("key")
                .send()
                .await;
            results.push((put.status, acl));
        }
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        let owner_full = (Permission::FullControl, Some(owner.as_str()), None);
        let expected = [
            vec![
                owner_full.clone(),
                (Permission::Write, None, Some(LOG)),
                (Permission::ReadAcp, None, Some(LOG)),
            ],
            vec![
                (Permission::Read, Some(owner.as_str()), None),
                (Permission::Read, None, Some(LOG)),
            ],
            vec![owner_full.clone(), owner_full.clone()],
            vec![owner_full.clone(), owner_full.clone()],
            vec![owner_full],
        ];
        for ((status, acl), grants) in results.into_iter().zip(expected) {
            assert_eq!(status, 200);
            assert_exact_grants(acl.unwrap().grants(), &grants, "ordinary PUT");
        }
    });
}

#[test]
fn test_put_acl_policy_uses_first_field_without_merging_repeated_grants() {
    s3_tests::run(async {
        let client = CTX.client();
        let bucket =
            s3_tests::create_bucket_with_ownership(client, ObjectOwnership::ObjectWriter).await;
        let owner = bucket_owner_id(client, &bucket).await;
        let quoted = format!(r#"id="{owner}""#);
        let bare = format!("id={owner}");
        let policy = serde_json::json!({
            "Version":"2012-10-17",
            "Statement":[{
                "Effect":"Deny",
                "Principal":"*",
                "Action":"s3:PutObject",
                "Resource":format!("arn:aws:s3:::{bucket}/key"),
                "Condition":{"StringEquals":{"s3:x-amz-grant-read":quoted}}
            }]
        });
        client
            .put_bucket_policy()
            .bucket(&bucket)
            .policy(policy.to_string())
            .send()
            .await
            .unwrap();
        let put = |fields: &[(&str, &str)]| {
            s3_tests::raw_object_with("PUT", &bucket, "key", b"acl", fields).status
        };
        let first = ("x-amz-grant-read", quoted.as_str());
        let second = ("x-amz-grant-read", bare.as_str());
        // Wait for a positive observation of the deny before testing field order.
        let deadline = std::time::Instant::now() + Duration::from_secs(90);
        let control = loop {
            let status = put(&[first]);
            if status != 200 || std::time::Instant::now() >= deadline {
                break status;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let repeated = put(&[first, second]);
        let reversed = put(&[second, first]);
        let joined = put(&[(first.0, &format!("{quoted},{bare}"))]);
        client
            .delete_bucket_policy()
            .bucket(&bucket)
            .send()
            .await
            .unwrap();
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        assert_eq!((control, repeated, reversed, joined), (403, 403, 200, 200));
    });
}

#[test]
fn test_put_acl_grant_limit_is_cumulative_after_each_field() {
    use s3_tests::shape::{assert_shape, error_response_headers, shape};
    s3_tests::run(async {
        const READ: &str = "x-amz-grant-read";
        const WRITE: &str = "x-amz-grant-write";
        const LIMIT: &str = "Exceeded number of grantees per ACL";
        let client = CTX.client();
        let bucket =
            s3_tests::create_bucket_with_ownership(client, ObjectOwnership::ObjectWriter).await;
        let owner = bucket_owner_id(client, &bucket).await;
        let grant = format!(r#"id="{owner}""#);
        let hundred = vec![grant.as_str(); 100].join(",");
        let over = format!("{hundred},{grant}");
        let malformed = format!("{grant},bad");
        let original =
            s3_tests::raw_object_with("PUT", &bucket, "key", b"original", &[(READ, &hundred)]);
        let put = |fields: &[(&str, &str)]| {
            s3_tests::raw_object_with("PUT", &bucket, "key", b"replacement", fields)
        };
        let cases = [
            (put(&[(READ, &over)]), LIMIT, READ, &over),
            (
                put(&[(READ, &hundred), (READ, &grant)]),
                LIMIT,
                READ,
                &grant,
            ),
            (
                put(&[(WRITE, &grant), (READ, &hundred)]),
                LIMIT,
                WRITE,
                &grant,
            ),
            (put(&[(READ, &over), (WRITE, "bad")]), LIMIT, READ, &over),
            (
                put(&[(READ, &hundred), (READ, &malformed)]),
                "Argument format not recognized",
                READ,
                &malformed,
            ),
        ];
        let readback = s3_tests::raw_object("GET", &bucket, "key");
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        assert_eq!(original.status, 200);
        for (response, message, name, value) in cases {
            let xml=format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code><Message>{message}</Message><ArgumentName>{name}</ArgumentName><ArgumentValue>{value}</ArgumentValue><RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>");
            assert_shape(
                name,
                &response,
                &shape()
                    .status(400)
                    .headers(error_response_headers())
                    .body(xml),
            );
        }
        assert_eq!(readback.status, 200);
        assert_eq!(readback.body, "original");
    });
}

#[test]
fn test_put_acl_non_ascii_octets_are_not_whitespace() {
    s3_tests::run(async {
        const READ: &str = "x-amz-grant-read";
        const FORMAT: &str = "Argument format not recognized";
        let client = CTX.client();
        let bucket =
            s3_tests::create_bucket_with_ownership(client, ObjectOwnership::ObjectWriter).await;
        let owner = bucket_owner_id(client, &bucket).await;
        let original = s3_tests::raw_object_with("PUT", &bucket, "key", b"original", &[]);
        let mut cases = Vec::new();
        for (header, field, message, name, value) in [
            (
                READ,
                format!("id=\u{a0}{owner}"),
                "Invalid id",
                "id",
                format!("Â\u{a0}{owner}"),
            ),
            (
                READ,
                format!("id\u{a0}={owner}"),
                FORMAT,
                READ,
                format!("idÂ\u{a0}={owner}"),
            ),
            (
                READ,
                format!("id=\"{owner}\"\u{a0}"),
                FORMAT,
                READ,
                format!("id=\"{owner}\"Â\u{a0}"),
            ),
            (
                READ,
                format!("id={owner},\u{a0}id={owner}"),
                FORMAT,
                READ,
                format!("id={owner},Â\u{a0}id={owner}"),
            ),
            (READ, "id=é".into(), "Invalid id", "id", "Ã©".into()),
            (
                READ,
                "uri=é".into(),
                "Invalid group uri",
                "uri",
                "Ã©".into(),
            ),
            ("x-amz-acl", "é".into(), "", "x-amz-acl", "Ã©".into()),
        ] {
            // The raw HTTP test client rejects non-ASCII request headers.
            let result = client
                .put_object()
                .bucket(&bucket)
                .key("key")
                .body(ByteStream::from_static(b"replacement"))
                .customize()
                .mutate_request(move |req| {
                    req.headers_mut().insert(header, field.clone());
                })
                .send()
                .await;
            cases.push((result, message, name, value));
        }
        let readback = s3_tests::raw_object("GET", &bucket, "key");
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        assert_eq!(original.status, 200);
        for (result, message, name, value) in cases {
            let error = result.unwrap_err();
            let response = error.raw_response().unwrap();
            assert_eq!(response.status().as_u16(), 400);
            let request_id = response.headers().get("x-amz-request-id").unwrap();
            let host_id = response.headers().get("x-amz-id-2").unwrap();
            let body = std::str::from_utf8(response.body().bytes().unwrap()).unwrap();
            assert_eq!(body,format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InvalidArgument</Code><Message>{message}</Message><ArgumentName>{name}</ArgumentName><ArgumentValue>{value}</ArgumentValue><RequestId>{request_id}</RequestId><HostId>{host_id}</HostId></Error>"));
        }
        assert_eq!(readback.status, 200);
        assert_eq!(readback.body, "original");
    });
}

#[test]
fn test_put_acl_anonymous_canonical_user_is_public_but_not_all_users() {
    use s3_tests::{raw_alt_object_request, raw_anonymous, raw_object_with, RawAltObjectRequest};
    s3_tests::run(async {
        const ANON: &str = "65a011a29cdf8ec533ec3d1ccaae921c";
        let grant = format!("id={ANON}");
        let client = CTX.client();
        let bucket =
            s3_tests::create_bucket_with_ownership(client, ObjectOwnership::ObjectWriter).await;
        let mut denied = Vec::new();
        for name in [
            "x-amz-grant-read",
            "x-amz-grant-write",
            "x-amz-grant-read-acp",
            "x-amz-grant-write-acp",
            "x-amz-grant-full-control",
        ] {
            denied.push((
                name,
                raw_object_with("PUT", &bucket, "key", b"test", &[(name, &grant)]),
            ));
        }
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        for (name, response) in denied {
            assert_eq!(response.status, 403, "{name}");
            assert!(
                response.body.contains("<Code>AccessDenied</Code>"),
                "{name}"
            );
        }
        let bucket =
            s3_tests::create_acl_enabled_bucket(client, ObjectOwnership::ObjectWriter).await;
        let mut results = Vec::new();
        for (header, permission, expected) in [
            ("x-amz-grant-read", Permission::Read, (200, 403)),
            ("x-amz-grant-read-acp", Permission::ReadAcp, (403, 200)),
        ] {
            let put = raw_object_with("PUT", &bucket, "key", b"test", &[(header, &grant)]);
            let acl = client
                .get_object_acl()
                .bucket(&bucket)
                .key("key")
                .send()
                .await;
            let get = raw_anonymous("GET", &bucket, "key", None).status;
            let get_acl = raw_anonymous("GET", &bucket, "key", Some("acl")).status;
            let alt =
                raw_alt_object_request(RawAltObjectRequest::new("GET", &bucket, "key")).status;
            results.push((put.status, acl, permission, (get, get_acl), expected, alt));
        }
        delete_all_and_bucket(client, &bucket, &["key".into()]).await;
        for (status, acl, permission, actual, expected, alt) in results {
            assert_eq!(status, 200);
            assert_exact_grants(
                acl.unwrap().grants(),
                &[(permission, Some(ANON), None)],
                "anonymous canonical user",
            );
            assert_eq!(actual, expected);
            assert_eq!(alt, 403);
        }
    });
}
