// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

use aws_sdk_s3::primitives::ByteStream;
use s3_tests::server::{TEST_ACCESS_KEY, TEST_REGION, TEST_SECRET_KEY};

#[tokio::main]
async fn main() {
    let server = s3_tests::TestServer::start_http().await;
    let client = s3_tests::build_client_with_ca(
        server.endpoint(),
        TEST_ACCESS_KEY,
        TEST_SECRET_KEY,
        TEST_REGION,
        None,
    );
    let bucket = s3_tests::unique_bucket();
    client.create_bucket().bucket(&bucket).send().await.unwrap();

    eprintln!("COST_BEGIN direct_put");
    client
        .put_object()
        .bucket(&bucket)
        .key("cost-direct")
        .body(ByteStream::from(vec![0x51; 4 * 1024]))
        .send()
        .await
        .unwrap();
    eprintln!("COST_END direct_put");

    let upload = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key("cost-part")
        .send()
        .await
        .unwrap();
    let upload_id = upload.upload_id().unwrap();
    eprintln!("COST_BEGIN upload_part");
    client
        .upload_part()
        .bucket(&bucket)
        .key("cost-part")
        .upload_id(upload_id)
        .part_number(1)
        .body(ByteStream::from(vec![0x52; 8 * 1024 * 1024]))
        .send()
        .await
        .unwrap();
    eprintln!("COST_END upload_part");
}
