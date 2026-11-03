# Exact S3 error renderer inventory

This hand-maintained inventory records selected **complete renderer shapes**, not
just S3 code/status pairs. It is test input only and does not implement a runtime
contract or allow callers to select error sets. The inventoried multipart families
are missing-uploadId (`UploadPartMissingUploadId`, `UploadPartCopyMissingUploadId`)
and invalid-partNumber (`InvalidUploadPartNumber`, `InvalidUploadPartCopyNumber`),
in `missing-upload-id.json` and `invalid-part-number.json`. The pre-operation
`PutMultipartUploadMethodNotAllowed` shape is in `missing-part-number.json`.
`no-such-upload.json` distinguishes the shared `NoSuchUpload` renderer from
`CompleteMultipartNoSuchUpload`. `completion-part-errors.json` records the specialized
`CompleteMultipartInvalidPart`, `CompleteMultipartInvalidPartOrder` and
`CompleteMultipartEntityTooSmall` constructors. `malformed-xml.json` records the
declaration-bearing MalformedXML shape (scoped to PutBucketTagging here) and the
declaration-free completion shape. `checksum-errors.json` distinguishes digest
mismatch, missing completion part checksums and malformed completion checksum
headers. `upload-part-copy-errors.json` records copy-source range and If-Match
failure shapes. `object-conditional-errors.json` records scoped GetObject
precondition-failed XML and headers-only not-modified responses. Other errors
are not yet inventoried here.

Each entry names its effective operation(s), or explicitly records a pre-operation
request surface, together with narrowly scoped request facts, proposed failure-stage
classification, response channel, HTTP status, S3 code,
required/absent semantic headers, literal body template, and provenance. Identity
strings are inventory keys, not yet a production `S3WireErrorKind` type. The
`stage_inventory` field is descriptive: it is not an authoritative runtime stage
token, and no precedence or allowed-set enforcement follows from it.

The body template is literal, independently of production XML helper functions.
`{{request_id}}` and `{{host_id}}` vary, with the same values required in headers
and XML. Neither family includes Resource. ArgumentName is literally `partNumber`.
For missing-uploadId, ArgumentValue is also literally `partNumber`, not the numeric
query value. For invalid-partNumber, `{{argument_value}}` echoes the rejected value
with XML escaping; scoped oracle values are empty, `0` (first duplicate), and
`10001`. The ordinary-upload shapes include the XML declaration and newline; copy
shapes omit both despite sharing the corresponding `InvalidArgument`/400 result
and message.

The missing-partNumber shape is a pre-operation protocol failure: routing rejects
`PUT ?uploadId=...` without partNumber before copy-header refinement. It does not
invent a Smithy identity or add a new routed protocol-only operation. The ordinary
and copy oracle cases share this one 405 renderer, including the XML declaration,
`Allow: DELETE, POST, GET`, Method `PUT` and ResourceType `UPLOAD` (not Resource or
ArgumentName/ArgumentValue). The local test renders the actual route error; its
opaque upload ID is only a routing discriminator, not a real upload. The scoped
AWS cases use existing uploads, and this inventory does not claim missing-upload,
authorization or other competing-error precedence.

The NoSuchUpload family echoes `{{upload_id}}` with XML escaping and includes no
Resource or argument fields. The ordinary renderer includes the XML declaration
and is scoped here to AbortMultipartUpload, ListParts and UploadPart without a
copy source. CompleteMultipartUpload uses a distinct declaration-free constructor,
returned as Rust `Ok(S3Response)` from dispatch but with **HTTP 404**, not a
successful response containing an embedded error. The inventory records that
channel as `specialized_pre_commit_xml`, with a separate renderer entrypoint.

Both NoSuchUpload entries are scoped to the oracle's `wrong-key` cases: an active
upload is addressed under a different key. The completion oracle sends a malformed
`<` body and observes NoSuchUpload, establishing only this particular lookup-before-
body-parse outcome, not general validation or authorization precedence. Local
snapshots construct each renderer with synthetic IDs; they do not perform backend
existence checks or test dispatch selection. The model-membership check records
NoSuchUpload as modeled for AbortMultipartUpload only within the inventoried scope;
other operation/error memberships are not fabricated. UploadPartCopy is not included
in this family yet.

The three completion-part constructors also produce declaration-free pre-commit
HTTP 400 responses locally, returned as Rust `Ok(S3Response)` by dispatch. Their
fields differ: InvalidPart echoes UploadId, PartNumber and ETag; InvalidPartOrder
only UploadId; EntityTooSmall echoes ProposedSize, MinSizeAllowed, PartNumber and
ETag, without UploadId. InvalidPart's message has **two spaces** after the first
sentence. ETag formatting removes one complete enclosing quote pair, then XML
escapes the remaining text; numeric fields use full decimal values. Tests pin
these details independently of production XML helpers. Local robustness cases
include unpaired quotes, cross-field template-marker text and numeric extremes;
these are constructor-formatting tests, not service profiles or AWS observations.

The completion-part oracle cases use a mismatched part ETag, valid parts in
reverse order, and two 100-byte parts respectively. These cases verify body and
semantic-header shapes, but their shared `assert_complete_multipart_raw_error`
helper accepts either the expected 400 or an embedded-error 200 envelope. The
inventory therefore marks channel/status as `local_constructor` scope and
records `oracle_test_accepted_statuses`; a passing oracle test does **not** establish
a particular observed status/channel or an exhaustive AWS-allowed envelope set.
Successful-response embedded-error handling remains separate outstanding work.

The MalformedXML pair has the same fixed public message, independent of internal
parser reasons, and no Resource or argument fields. The ordinary form includes
the XML declaration; the completion form omits it. Local tests additionally show
that generic `MalformedXMLNoDecl` rendering is byte-for-byte equivalent to the
completion constructor. `local_shape_aliases` describes that equivalence only:
it does not assign the generic variant to CompleteMultipartUpload, its specialized
channel, or any other operation contract. Internal reason text is tested with
empty, secret-like, XML-injection and marker-shaped strings and must never reach
the response body.

The ordinary MalformedXML oracle is a dedicated full-shape PutBucketTagging test
with Content-MD5 and a TagSet missing its Tagging wrapper. The completion oracle
is the upload-ID matrix's `encoded-valid` case: an active upload with a malformed
`<` completion body. Both scoped oracle assertions require HTTP 400 and full
body/semantic-header shapes, unlike the broader envelope assertions for the three
completion-part errors above. These scoped cases do not establish global parser,
authorization or existence-check precedence.

The checksum entries use the ordinary `Err`-rendering entrypoint locally, not the
specialized completion constructors. ChecksumDigestMismatch has a declaration-bearing
BadDigest message, scoped to PutObject with a mismatched inline CRC32 checksum.
It is not an alias for generic BadDigest or Content-MD5 mismatch. Missing-part-
checksum and malformed-header completion errors are separate declaration-free
InvalidRequest messages, with no Resource, UploadId, argument or digest-value fields.
The first embeds lowercase `sha256` and the part number in its message; the second
names `x-amz-checksum-sha256` without echoing its bad value. Text escaping preserves
literal quotes while escaping XML metacharacters. Local injection/entity/marker
and numeric-extreme tests do not assign arbitrary algorithms or headers to any
supported request profile.

The existing test named `test_complete_multipart_checksum_mismatch_error_shape`
actually supplies a malformed SHA256 header (`bad`), not a valid-but-mismatched
digest. Its InvalidRequest result is kept distinct from BadDigest. The two
completion checksum oracles use the same 400-or-embedded-200 assertion helper as
the completion-part tests: channel/status claims are explicitly local-renderer
scoped. The CRC32 PutObject oracle, in contrast, asserts strict HTTP 400. No
completion BadDigest shape or global checksum/authorization precedence is inferred.

The UploadPartCopy source errors are both declaration-free, but have different
codes and fields. An out-of-bounds `bytes=0-9999` source range on a 1000-byte source
returns InvalidArgument/400, with the source size in the message and the range in
ArgumentValue. It is not the generic InvalidRange/416 shape. A mismatched source
If-Match returns PreconditionFailed/412 and Condition literally
`x-amz-copy-source-If-Match` (including that response casing), without echoing the
ETag. It differs from the declaration-bearing generic PreconditionFailed renderer
even when code/status and condition are the same. Local contrast tests preserve
these differences; they do **not** yet prevent a generic error escaping from a
copy path at runtime.

These two oracle cases use an existing destination upload and valid source
objects, and assert strict HTTP 400/412, full bodies and semantic headers. They do
not establish source/destination authorization or competing-failure precedence,
other copy-source conditions, CopyObject behavior, or unconditional request error
sets. Classification tests show the copy-source presence discriminator, not runtime
contract enforcement. Local metacharacter/entity/marker and source-size edge
cases pin XML-field versus XML-text escaping without adding AWS profiles.

The GetObject conditional entries deliberately separate two channels. Mismatched
If-Match yields a declaration-bearing PreconditionFailed/412 XML body with Condition
`If-Match`. Its primary `precondition_failed_with_ids` constructor and generic
PreconditionFailed renderer are locally shape-equivalent, not separately allowed
operation/profile assignments. Matching If-None-Match yields NotModified/304 with
ETag, Last-Modified and wire-ID headers, an empty body, and **no serialized S3 error
code** (`code: null` in the inventory). It must not be modeled as an XML error whose
code happens to be NotModified.

The conditional oracle asserts exact 304/412 and full body/semantic header shapes.
Local headers-only tests exercise conversion with no stream and no body, ID injection,
literal independently specified HTTP dates, and exact ETag preservation. Date-edge
and marker-shaped ETag examples are local formatting checks, not AWS object profiles.
The oracle also tests a conditional PUT, but that profile is not added to these
GetObject-scoped entries. Neither these constructor tests nor route classification
establish runtime conditional/unconditional allowed sets or competing-error precedence.

`renderer_inventory_tests` checks all nineteen identities against existing error rendering
and HTTP response conversion, using two sets of IDs and a resource sentinel that
must not appear in any literal body. It also checks copy-header classification
for the operation-bound routes, early route rejection for missing-partNumber, and
that the provenance test/case references resolve.
It does **not** prove that dispatch can only select that error in the recorded
stage/profile. Negative runtime contract tests remain future work. Local-only
formatting/security regressions additionally cover XML metacharacters, attempted
element injection, Unicode, entity-like text and literal template-marker text in
rejected values. Their expected escaping strings are literal, not generated by
production XML helpers. These cases preserve current formatting but are **not**
AWS observations and do not expand the inventory's oracle scope.

## Provenance and transport scope

The four multipart-argument shapes are non-modeled extensions: the pinned S3 Smithy
operations have no modeled errors. The NoSuchUpload entries record their mixed
model/oracle membership separately as described above. The missing-partNumber shape
is explicitly pre-operation and is not assigned a fabricated Smithy mapping. Their provenance
is the existing AWS oracle cases in
`crates/s3-tests/tests/multipart.rs`. CompleteMultipartUpload has no modeled errors;
the three completion-part shapes require oracle extensions rather than invented
model membership. The two MalformedXML profiles also have no modeled errors and
are recorded as oracle extensions. The checksum entries check absence of their
specific modeled operation/error pairs; PutObject has other modeled errors, but
not the inventoried BadDigest shape. UploadPartCopy has no modeled errors, so its
two inventoried source failures are also oracle extensions. GetObject has other
modeled errors, but neither inventoried conditional response has a modeled error
shape in the pinned service:


```sh
./scripts/aws-tests --test multipart test_multipart_upload_id_wire_matrix -- --exact
./scripts/aws-tests --test multipart test_upload_part_number_wire_matrix -- --exact
./scripts/aws-tests --test multipart test_upload_part_copy_number_wire_matrix -- --exact
./scripts/aws-tests --test multipart test_complete_multipart_invalid_part_error_shape -- --exact
./scripts/aws-tests --test multipart test_complete_multipart_invalid_part_order_error_shape -- --exact
./scripts/aws-tests --test multipart test_complete_multipart_entity_too_small_error_shape -- --exact
./scripts/aws-tests --test tagging test_put_bucket_tagging_missing_wrapper_error_shape -- --exact
./scripts/aws-tests --test checksums test_put_object_bad_inline_checksum_error_shape -- --exact
./scripts/aws-tests --test multipart test_complete_multipart_checksum_mismatch_error_shape -- --exact
./scripts/aws-tests --test multipart test_complete_multipart_missing_part_checksum_error_shape -- --exact
./scripts/aws-tests --test multipart test_upload_part_copy_invalid_range_error_shape -- --exact
./scripts/aws-tests --test multipart test_upload_part_copy_source_if_match_failed_error_shape -- --exact
./scripts/aws-tests --test conditional test_conditional_response_shapes -- --exact
```

The upload-ID matrix passed again for both scoped NoSuchUpload renderers. It also
passed in the initial missing-uploadId inventory slice; the ordinary
and copy part-number matrices passed in the invalid-partNumber slice and were
rerun successfully for the pre-operation missing-partNumber slice. Each asserts the relevant
status, semantic headers and complete body against AWS (with request/host ID
placeholders), subject to the completion-part envelope limitation above. The three
completion-part tests also passed for their inventory slice. The dedicated tagging
test and upload-ID matrix passed again for the MalformedXML slice. All three
checksum shape tests passed for their slice, with the envelope limits above.
Both copy-source shape tests passed for their slice with strict status assertions.
The conditional-response shape test passed for the GetObject conditional slice.
The local literal
templates avoid making the local body check
tautological through the production helpers used by that external harness.

The external shape harness deliberately ignores transport framing headers, as
AWS can choose Content-Length or chunked encoding. Accordingly, `local_framing`
and `local_absent_headers` document current local response construction only:
the eighteen XML identities are streaming with no Content-Length, while NotModified
is empty and non-streaming with no local Content-Length. These framing/header
absence facts are not claimed as AWS oracle observations (the empty 304 body itself
is checked against AWS). Connection, Date, Server and transfer framing are not part of this
inventory's semantic header identity; Hyper adds transport details later.

An AWS test run is evidence for these particular cases, not for all competing
failure combinations, all stages, or all buffered/streaming request profiles.
The copy oracle additionally covers empty upload IDs, but that broader profile is
not assigned to the missing-uploadId inventory entry yet. The ordinary oracle has
more invalid-partNumber cases than copy; the shared scoped values above do not
claim identical oracle coverage for all other values. Keep contract expansion explicit.
