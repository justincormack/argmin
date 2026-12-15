// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration};
use s3_tests::{
    err_status, retrying_operation_aborted, send_signed_request,
    shape::{assert_shape, error_response_headers, shape},
    unique_bucket, RawResponse, SendRetryingOperationAborted, CTX,
};

fn assert_header_not_implemented(response: &RawResponse, header: &str) {
    let expected = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NotImplemented</Code>\
         <Message>A header you provided implies functionality that is not implemented</Message>\
         <Header>{header}</Header><RequestId>{{request_id}}</RequestId><HostId>{{host_id}}</HostId></Error>"
    );
    assert_directory_rejection(response, &expected);
}

fn assert_rename_not_implemented(response: &RawResponse) {
    assert_directory_rejection(response,
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NotImplemented</Code>\
         <Message>A query parameter you provided implies functionality that is not implemented</Message>\
         <QueryParameter>renameObject</QueryParameter><RequestId>{request_id}</RequestId>\
         <HostId>{host_id}</HostId></Error>"
    );
}

fn assert_directory_rejection(response: &RawResponse, expected: &str) {
    assert_shape(
        "PutObject directory feature",
        response,
        &shape()
            .status(501)
            .headers(error_response_headers())
            .header("cache-control", "no-store")
            .body(expected),
    );
}

async fn create_bucket_in_test_region(bucket: &str) {
    let mut request = CTX.client().create_bucket().bucket(bucket);
    if CTX.region() != "us-east-1" {
        let config = CreateBucketConfiguration::builder()
            .location_constraint(BucketLocationConstraint::from(CTX.region()))
            .build();
        request = request.create_bucket_configuration(config);
    }
    request
        .send_retrying_operation_aborted("create directory feature test bucket")
        .await
        .unwrap();
}

async fn cleanup_bucket(bucket: &str, keys: &[&str]) {
    for key in keys {
        let _ = s3_tests::delete_object_retrying_operation_aborted(CTX.client(), bucket, key).await;
    }
    let _ = CTX
        .client()
        .delete_bucket()
        .bucket(bucket)
        .send_retrying_operation_aborted("delete directory feature test bucket")
        .await;
}

async fn put_object(bucket: &str, key: &str, body: &'static [u8]) {
    retrying_operation_aborted("put directory feature object", || async move {
        CTX.client()
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(body))
            .send()
            .await
    })
    .await;
}

#[test]
fn test_put_object_write_offset_bytes_not_implemented_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        let key = "offset";
        let url = format!("{}/{}/{}", CTX.endpoint(), bucket, key);

        let response =
            send_signed_request("PUT", &url, b"hello", [("x-amz-write-offset-bytes", "0")]);
        assert_header_not_implemented(&response, "x-amz-write-offset-bytes");

        let get_result = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await;
        assert!(
            get_result.is_err(),
            "expected no object to be created when x-amz-write-offset-bytes is rejected"
        );

        cleanup_bucket(&bucket, &[key]).await;
    });
}

#[test]
fn test_put_object_rename_source_not_implemented_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        let key = "dst";
        let url = format!("{}/{}/{}", CTX.endpoint(), bucket, key);

        let response =
            send_signed_request("PUT", &url, b"hello", [("x-amz-rename-source", "/src")]);
        assert_header_not_implemented(&response, "x-amz-rename-source");

        let get_result = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await;
        assert!(
            get_result.is_err(),
            "expected no object to be created when x-amz-rename-source is rejected"
        );

        cleanup_bucket(&bucket, &[key]).await;
    });
}

#[test]
fn test_put_object_rename_object_query_not_implemented_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        let key = "dst";
        let url = format!("{}/{}/{}?renameObject", CTX.endpoint(), bucket, key);

        let response = send_signed_request("PUT", &url, b"hello", [] as [(&str, &str); 0]);
        assert_rename_not_implemented(&response);

        let get_result = CTX
            .client()
            .get_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await;
        assert!(
            get_result.is_err(),
            "expected no object to be created when ?renameObject is rejected"
        );

        cleanup_bucket(&bucket, &[key]).await;
    });
}

#[test]
fn test_get_bucket_session_query_is_ignored_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;

        let response = send_signed_request(
            "GET",
            &format!("{}/{}?session", CTX.endpoint(), bucket),
            b"",
            [("x-amz-create-session-mode", "ReadWrite")],
        );
        assert_eq!(
            response.status, 200,
            "unexpected status: {}",
            response.status
        );
        assert!(
            response.body.contains("<ListBucketResult"),
            "expected GET ?session on a standard bucket to behave like ListObjectsV1, got {}",
            response.body
        );

        cleanup_bucket(&bucket, &[]).await;
    });
}

#[test]
fn test_delete_object_if_match_last_modified_time_not_implemented_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        put_object(&bucket, "obj", b"hello").await;

        let result = CTX
            .client()
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .if_match_last_modified_time(DateTime::from_secs(0))
            .send()
            .await;
        assert_eq!(err_status(&result), 501);

        cleanup_bucket(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_delete_object_if_match_size_not_implemented_on_standard_bucket() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        put_object(&bucket, "obj", b"hello").await;

        let result = CTX
            .client()
            .delete_object()
            .bucket(&bucket)
            .key("obj")
            .if_match_size(5)
            .send()
            .await;
        assert_eq!(err_status(&result), 501);

        cleanup_bucket(&bucket, &["obj"]).await;
    });
}

#[test]
fn test_put_object_directory_feature_precedence_and_ignored_rename_conditions() {
    s3_tests::run(async {
        let bucket = unique_bucket();
        create_bucket_in_test_region(&bucket).await;
        let url = format!("{}/{}/dst", CTX.endpoint(), bucket);
        let rename = format!("{url}?renameObject");
        let both = send_signed_request(
            "PUT",
            &rename,
            b"hello",
            [
                ("x-amz-write-offset-bytes", "0"),
                ("x-amz-rename-source", "/src"),
            ],
        );
        let offset = send_signed_request(
            "PUT",
            &rename,
            b"hello",
            [("x-amz-write-offset-bytes", "0")],
        );
        let query = send_signed_request("PUT", &rename, b"hello", [("if-match", "*")]);
        let standalone = [
            ("x-amz-rename-source-if-match", "\"abc\""),
            ("x-amz-rename-source-if-none-match", "*"),
            (
                "x-amz-rename-source-if-modified-since",
                "Sun, 06 Nov 1994 08:49:37 GMT",
            ),
            (
                "x-amz-rename-source-if-unmodified-since",
                "Sun, 06 Nov 1994 08:49:37 GMT",
            ),
        ]
        .map(|header| send_signed_request("PUT", &url, b"ordinary", [header]));
        let read = send_signed_request("GET", &url, b"", [] as [(&str, &str); 0]);
        cleanup_bucket(&bucket, &["dst"]).await;

        assert_eq!(read.status, 200);
        assert_eq!(read.body, "ordinary");
        assert_header_not_implemented(&both, "x-amz-rename-source");
        assert_header_not_implemented(&offset, "x-amz-write-offset-bytes");
        assert_rename_not_implemented(&query);
        for response in standalone {
            assert_eq!(response.status, 200, "{response:?}");
            assert!(response.body.is_empty());
        }
    });
}
