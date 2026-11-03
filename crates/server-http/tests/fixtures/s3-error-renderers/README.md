# Exact S3 error renderer inventory

This hand-maintained inventory records selected **complete renderer shapes**, not
just S3 code/status pairs. It is test input only and does not implement a runtime
contract or allow callers to select error sets. The initial bounded family is
`UploadPartMissingUploadId` and `UploadPartCopyMissingUploadId` in
`missing-upload-id.json`; other errors are not yet inventoried here.

Each entry names its effective operation and narrowly scoped request facts,
proposed failure-stage classification, response channel, HTTP status, S3 code,
required/absent semantic headers, literal body template, and provenance. Identity
strings are inventory keys, not yet a production `S3WireErrorKind` type. The
`stage_inventory` field is descriptive: it is not an authoritative runtime stage
token, and no precedence or allowed-set enforcement follows from it.

The body template is literal, independently of production XML helper functions.
Only `{{request_id}}` and `{{host_id}}` vary, with the same values required in
headers and XML. Neither shape includes Resource. ArgumentName and ArgumentValue
are both literally `partNumber`, not the numeric query value. The ordinary-upload
shape includes the XML declaration and newline; the copy shape omits both despite
having the same `InvalidArgument`/400 result and message.

`renderer_inventory_tests` checks both identities against existing error rendering
and HTTP response conversion, using two sets of IDs and a resource sentinel that
must not appear in either literal body. It also checks copy-header classification
for the scoped route and verifies the provenance test/case references resolve.
It does **not** prove that dispatch can only select that error in the recorded
stage/profile. Negative runtime contract tests remain future work.

## Provenance and transport scope

Both shapes are non-modeled extensions: the pinned S3 Smithy operations have no
modeled errors. Their provenance is the existing AWS oracle cases in
`crates/s3-tests/tests/multipart.rs`:

```sh
./scripts/aws-tests --test multipart test_multipart_upload_id_wire_matrix -- --exact
./scripts/aws-tests --test multipart test_upload_part_copy_number_wire_matrix -- --exact
```

Both commands passed during this inventory slice. Each asserts the relevant
status, semantic headers and complete body against AWS (with request/host ID
placeholders). The new local literal templates avoid making the local body check
tautological through the production helpers used by that external harness.

The external shape harness deliberately ignores transport framing headers, as
AWS can choose Content-Length or chunked encoding. Accordingly, `local_framing`
and `local_absent_headers` document current local response construction only:
both are streaming XML with no Content-Length. They are not claimed as AWS oracle
observations. Connection, Date, Server and transfer framing are not part of this
inventory's semantic header identity; Hyper adds transport details later.

An AWS test run is evidence for these particular cases, not for all competing
failure combinations, all stages, or all buffered/streaming request profiles.
The copy oracle additionally covers empty upload IDs, but that broader profile is
not assigned to the inventory entry yet. Keep contract expansion explicit.
