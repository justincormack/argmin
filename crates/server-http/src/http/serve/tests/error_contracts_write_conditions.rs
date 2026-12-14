// Copyright The Argmin Authors.
// SPDX-License-Identifier: Apache-2.0

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_evaluated_conditions_preserve_412_and_missing_if_match_404_in_both_body_modes()
{
    for streaming in [false, true] {
        for (existing, header, value) in [
            (false, "if-match", "\"missing-etag\""),
            (true, "if-none-match", "*"),
            (true, "if-match", "\"wrong-etag\""),
        ] {
            let tmp = test_util::tempdir();
            let mut frontend = setup_frontend(tmp.path());
            let host = format!("contract-write-condition-{streaming}-{existing}-{header}");
            Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(host.as_str());
            create_test_bucket(&frontend, "contract-bucket");
            if existing {
                put_test_object(&frontend, "contract-bucket", "key", b"original payload");
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let _observer =
                crate::http::contracts::testing::observe_host(&host, move |observation| {
                    let _ = tx.send(observation);
                });
            let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
            let path = "/contract-bucket/key";
            // Socket mode must exercise real durable stream finalization,
            // rather than its small-body direct-PUT optimization.
            let payload = vec![
                b'p';
                if streaming {
                    storage::INTERNAL_SEGMENT_SIZE + 17
                } else {
                    37
                }
            ];
            let response = if streaming {
                let signed = sign_headers("PUT", path, &addr, &payload, &[(header, value)]);
                let request = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\n{header}: {value}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len());
                ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, &payload))
            } else {
                let signed = sign_headers("PUT", path, "localhost", &payload, &[(header, value)]);
                let parts = make_parts(
                    "PUT",
                    path,
                    &[
                        ("host", "localhost"),
                        ("authorization", &signed.authorization),
                        ("x-amz-date", &signed.amz_date),
                        ("x-amz-content-sha256", &signed.amz_content_sha256),
                        (header, value),
                    ],
                );
                let request = S3Request::from_hyper(
                    parts,
                    bytes::Bytes::copy_from_slice(&payload),
                    TransportSecurity::Tls,
                    0,
                )
                .unwrap();
                let response = frontend.handle_s3_request(request);
                let response = crate::http::s3_response_to_hyper(
                    response,
                    None,
                    4,
                    crate::http::ResponseFailureDiagnostics::new(false, false),
                );
                let (parts, body) = response.into_parts();
                let body = http_body_util::BodyExt::collect(body)
                    .await
                    .unwrap()
                    .to_bytes();
                ContractWireResponse {
                    status: parts.status.as_u16(),
                    headers: parts
                        .headers
                        .iter()
                        .map(|(name, value)| {
                            (
                                name.as_str().to_string(),
                                value.to_str().unwrap().to_string(),
                            )
                        })
                        .collect(),
                    body: String::from_utf8(body.to_vec()).unwrap(),
                }
            };
            assert_eq!(response.status, if existing { 412 } else { 404 });
            let request_id = response.assert_xml_headers(&host, None);
            let expected = if existing {
                format!(concat!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>PreconditionFailed</Code>",
                    "<Message>At least one of the pre-conditions you specified did not hold</Message>",
                    "<Condition>{condition}</Condition><RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"), request_id=request_id, host=host, condition=if header == "if-match" { "If-Match" } else { "If-None-Match" })
            } else {
                format!(
                    concat!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NoSuchKey</Code>",
                        "<Message>The specified key does not exist.</Message><Key>key</Key>",
                        "<RequestId>{request_id}</RequestId><HostId>{host}</HostId></Error>"
                    ),
                    request_id = request_id,
                    host = host
                )
            };
            assert_eq!(response.body, expected);
            let observation = rx
                .try_recv()
                .expect("actual PUT predicate producer and mapper");
            assert_eq!(
                observation.profile,
                if streaming {
                    "Put { conditional: true, body: Streaming }"
                } else {
                    "Put { conditional: true, body: Buffered }"
                }
            );
            assert_eq!(observation.stage, "Execution");
            assert_eq!(observation.channel, "OrdinaryXml");
            assert_eq!(
                observation.identity,
                if existing {
                    "PreconditionFailed"
                } else {
                    "WriteSubjectMissing"
                }
            );
            assert!(observation.evaluation_matches);
            assert_eq!(
                observation.source_code,
                if existing {
                    "PreconditionFailed"
                } else {
                    "NoSuchKey"
                }
            );
            assert_eq!(observation.wire_status, response.status);
            assert_eq!(
                storage::test_support::stream_upload_session_count(&frontend.test_storage_cluster)
                    .unwrap(),
                0
            );
            let raw = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
            let readback = ContractWireResponse::from_wire(&raw);
            if existing {
                assert_eq!(readback.status, 200);
                assert_eq!(
                    readback.body, "original payload",
                    "failed conditional PUT must preserve committed bytes"
                );
            } else {
                assert_eq!(
                    readback.status, 404,
                    "failed If-Match must exclude publication"
                );
                assert!(!readback
                    .body
                    .contains(std::str::from_utf8(&payload).unwrap()));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_put_unsupported_condition_preserves_validation_order() {
    const HOST: &str = "contract-invalid-write-condition";
    let tmp = test_util::tempdir();
    let mut frontend = setup_frontend(tmp.path());
    Arc::get_mut(&mut frontend).unwrap().host_id = Arc::from(HOST);
    create_test_bucket(&frontend, "contract-bucket");
    let (addr, _server) = start_test_server(Arc::clone(&frontend)).await;
    let path = "/contract-bucket/key";
    let payload = b"must stay unpublished";
    for streaming in [false, true] {
        for incomplete_encryption in [false, true] {
            let mut headers = vec![("if-match", "*")];
            if incomplete_encryption {
                headers.push(("x-amz-server-side-encryption-customer-algorithm", "AES256"));
            }
            let response = if streaming {
                let signed = sign_headers("PUT", path, &addr, payload, &headers);
                let extras: String = headers.iter().map(|(k, v)| format!("{k}: {v}\r\n")).collect();
                let request = format!(
                    "PUT {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: {}\r\nx-amz-date: {}\r\n\
                     x-amz-content-sha256: {}\r\n{extras}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    signed.authorization, signed.amz_date, signed.amz_content_sha256, payload.len()
                );
                ContractWireResponse::from_wire(&send_raw_http_request(&addr, &request, payload))
            } else {
                let request = contract_buffered_put_headers(path, payload, &headers);
                contract_collect_buffered_put(frontend.handle_s3_request(request)).await
            };
            let id = response.assert_xml_headers(HOST, None);
            if incomplete_encryption {
                assert_eq!(response.status, 400, "{}", response.body);
                assert!(response.body.contains("must provide an appropriate secret key."));
            } else {
                assert_eq!(response.status, 501, "{}", response.body);
                assert_eq!(response.body, format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NotImplemented</Code>\
                     <Message>A header you provided implies functionality that is not implemented</Message>\
                     <Resource>{path}</Resource><RequestId>{id}</RequestId></Error>"
                ));
            }
        }
    }
    let read = send_raw_http_request(&addr, &contract_signed_get(&addr, &[]), b"");
    assert_eq!(ContractWireResponse::from_wire(&read).status, 404);
}
