<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# PickBucket presigned upload review

Reviewed 2026-12-18 against the [Act Security PickBucket advisory](https://act.security/resources/pickbucket-s3-vulnerability).

The advisory describes a presigned PUT whose signature covers the destination but omits an S3 operation header. If the server accepts that added header, it can treat the request as a copy while using the signer's access to the source object. AWS S3 rejects the unsigned header.

## Finding

The reviewed code rejects this request before copy processing. `crates/auth/src/request.rs` sends presigned requests through `presigned_unsigned_required_headers`. `crates/auth/src/sigv4.rs` includes every request `x-amz-` header except `x-amz-content-sha256` in that check and returns `UnsignedHeaders` for a header missing from `X-Amz-SignedHeaders`. `crates/server-http/src/http/mod.rs` authenticates the request before dispatching `PutObject`, where the copy source header selects the `CopyObject` path. The HTTP response for `UnsignedHeaders` is 403 with `HeadersNotSigned`.

This review finds no exposure to the specific unsigned copy source path described in the advisory. It does not certify every presigning, proxy, or authorization configuration.

## Regression coverage

`test_presigned_put_cannot_become_copy_object_with_unsigned_source` in `crates/s3-tests/tests/presigned.rs` creates a private source object and a presigned destination PUT. It checks that adding an unsigned copy source header returns 403 `AccessDenied` naming `x-amz-copy-source` in `HeadersNotSigned`, leaves the destination absent, and preserves the source. The test uses the normal S3 HTTP listener and also passed against AWS S3. AWS omitted the XML declaration in this error response, so the test accepts the two observed complete error-body formats, as documented in `guides/aws-compatibility.md`.

The adjacent tests cover unsigned headers on presigned GET and PUT, plus header based SigV4. Unit coverage in `crates/auth/src/request.rs` exercises the shared presigned header rule.

To run the focused regression, use `cargo nextest run -p s3-tests --test presigned test_presigned_put_cannot_become_copy_object_with_unsigned_source`.
