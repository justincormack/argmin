# S3 Operation Error Matching Plan

> **Active · 2026-12-13** · [Roadmap](README.md#active-plan-inventory)
>
> **Decision** — Enforce error contracts through Rust types, ownership, module
> privacy and exhaustive matches. Remove the source scanner and runtime response
> fingerprinting before extending this work to more operations. Use wire tests
> and selected AWS observations to establish behavior the compiler cannot prove.

## Status after the 32 rebased commits

| Area | Implemented | Remaining |
| --- | --- | --- |
| Request selection | 61 Smithy operations plus CORS OPTIONS and REST POST Object. Copy and part-copy are distinct effective operations. | Make dispatch exhaustive over typed handlers as each operation moves off the legacy path. |
| Model and wire evidence | 112 operations in the pinned model. Of 17 modeled error associations on routed operations, 12 are applicable and five unsupported. 41 local response identities cover 35 ordinary XML, five pre-commit completion XML and one headers-only response. | Add independent wire cases alongside changed paths. These counts measure different things and give no percentage of error coverage. |
| Production paths | Ordinary PutObject (buffered and streaming), GetObject and selected pre-operation intake failures reach the new mapper. | Remove duplicate dispatch and broad error inputs. Other operations still use legacy paths, including CopyObject, UploadPart and POST Object. |
| Storage and transport | Conditional evaluation, mutation evidence, retry pressure, publication recovery, GET preflight and committed aborts have production-path regressions. | Check remote pressure propagation, retain recovery and lifetime guarantees, and measure GET overhead. |

The rebased branch passed formatting, Clippy and 9,557 local tests. The separate
`scripts/check-storage-cluster-boundaries` check still fails on two test recovery
helpers. Resolve that before calling the current slice complete.

## Problem

A broad `ServerError` lets one operation expose an error that belongs to another.
Past regressions include conditional failures on unconditional requests and
overload reported as `OperationAborted`/409 instead of `SlowDown`/503. The most
valuable work so far preserves the facts needed to tell these cases apart,
including what happened to a write when a retry budget ran out.

The source scanner makes ordinary refactors depend on updating a second
description of the code. The response fingerprint detects changes **after**
rendering. If the renderer picks the wrong XML template, the fingerprint still
matches. Narrow the producer's result and test the bytes a client receives.

## Implementation Slices

### 1. Simplify the existing paths before expanding scope

- [ ] Restore the independent storage boundary check. Review the two test-only
  `settle` helpers in `crates/storage/src/cluster/retry_test_control.rs` and
  `retry_test_control/pending.rs`. Consolidate authorized test recovery behind
  the existing owner and verify settlement and cleanup. Keep the storage check.
- [ ] Delete `scripts/check-scoped-error-contracts`, its invoking test
  `scoped_runtime_source_boundaries_and_exit_baseline` in
  `http/contracts/structure_tests.rs` and the [temporary appendix](#temporary-scanner-input)
  together. Preserve protocol routing and intake regressions. Retire source-text
  assertions used as evidence of behavior in the renderer and Smithy tests.
  Keep the fixtures, model consistency tests and actual assertions on responses.
  Do not replace the scanner with token hashes, call-site lists, an AST checker
  or a generated inventory of permissible exits.
- [ ] Preserve request identity through a single owned request context. Create
  it at intake from the request trace and host ID and bind the selected contract
  to it. Rendering, preflight and Hyper conversion must all obtain wire IDs and
  the contract from that context. Carry it with the response into conversion.
  Eliminate independent ID, trace or contract arguments that could pair one
  request's XML with another request's headers or diagnostics.
- [ ] Remove runtime response fingerprinting. Give the renderer exclusive
  construction of an owned error response with private fields. Consume it once
  at Hyper conversion. Expose only CORS enrichment, the connection-close decision
  and HEAD suppression. Retain the context, diagnostics and original cause
  through flush or cancellation.
- [ ] Remove the body digest, header normalization pass and corresponding
  mutation tests in `http/contracts/mapped/shape.rs` and its callers. Keep the
  identity checks in `MappedFailure::validate_response` and the `WireIdsBinding`
  and `ContractBinding` regressions until the typed handoff makes mismatches
  impossible. Only then retire the remaining binding checks, obsolete
  `ResponseShape`, `PayloadBinding` and `ConversionFailure::Binding` machinery
  and superseded tests. Preserve checks for real conversion failures, request
  signatures, object checksums, verified EOF, framing and the Smithy pin.
- [ ] Consolidate ordinary buffered PUT/GET in `http/contracts/buffered.rs` and
  `dispatch_routed_on_admitted_route` in `http/mod.rs`. Route tests through
  production dispatch, remove the duplicate branches and retain distinct
  CopyObject selection. Make the legacy entry point accept only the remaining
  operations so a migrated handler cannot fall back to it.

### 2. Finish typed PUT, GET and protocol intake

- [ ] Start where each failure originates. Replace `Contract::permits` and
  the parallel `source_identities!` selections incrementally
  with exhaustive conversions from narrow results. Carry the underlying diagnostic
  separately. Remove each old permission check as its callers migrate. Avoid a
  second runtime table or a generic arm that turns unhandled S3 errors into 500s.
- [ ] Close the concrete GET validation gap. The current producer supplies
  `StandardObjectRead` but the mapper also accepts `Multipart` for
  `InvalidManagedEncryptionReadHeader`. For `KmsKeyId` that changes the XML
  declaration. Give GET a result that cannot carry a multipart context and pin
  the two wire shapes independently. Review demonstrated the gap by calling
  the mapper directly. The normal GET producer supplied the correct context.
- [ ] Use separate conditional and unconditional result types where the legal
  outcomes differ. Bind evaluation and conflict evidence to the actual execution,
  subject and predicate. Preserve real parsing, comparison and storage decisions.
  Two values of the same Rust type alone cannot establish that they belong to
  the same request.
- [ ] Trace lock-wait expiry and retry exhaustion through `admission.rs` and
  `session.rs` in `crates/storage/src/storage_node_server/` to the final caller.
  Remote paths can collapse pressure into
  `MetadataCommandContention` or lose `MetadataCommandRetryWorkExhausted` detail.
  Exercise local and remote retries through to the wire before claiming parity.
  Preserve publication knowledge. Review any necessary storage protocol change
  separately.
- [ ] Measure the cost of the shared HTTP/1 framing observer and flush barrier in
  `http/contracts/transport.rs` on successful GETs. Compare latency, throughput
  and admission lifetime under load and cancellation. Preserve the observed
  commit point and worker lifetime if simplifying the implementation.

Use the [acceptance checks](#acceptance-checks) before widening the migration.
The decision to keep a new type should be explainable by a specific invalid
construction it prevents or an ownership obligation it preserves.

### 3. Migrate the next operations by risk

Include the HTTP 200 embedded-error channel in **each** migration of
[CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html),
[UploadPartCopy](https://repost.aws/knowledge-center/s3-resolve-200-internalerror)
and [CompleteMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html).
Each operation needs its own wire tests before its migration is complete.

1. Start with object and bucket tagging, DeleteObject and CopyObject. Trace
   retry and conflict producers, including legacy `is_slow_down` decisions.
   Require operation-specific evidence for `OperationAborted`. Exercise source
   versus destination conditions and same-stage precedence where applicable.
2. For CompleteMultipartUpload, distinguish a pre-commit 4xx returned as
   Rust `Ok` from an error embedded in HTTP 200. Verify which completion
   failures use each on AWS. For DeleteObjects, distinguish whole-request
   failures from individual results, including partial success and quiet mode.
3. Extend to multipart creation, UploadPart, UploadPartCopy, abort, other
   metadata and ACL mutations, remaining reads and bucket operations, OPTIONS
   and POST Object. Include authentication, request-body and worker failures
   as each path moves. Keep STS, S3 Control and local endpoints separate.

For each change, take one production path from selection through its last
response or abort. Reuse types where the allowed outcomes are identical, add
the relevant wire and precedence tests, and delete that path's legacy handling.
The [inventory](#working-rendering-inventory) helps find cases. Growing a
standalone snapshot catalogue is outside the sequence.

## Effective Request Kind And Contract Selection

The dispatcher classifies the effective operation after routing, including
copy-source header presence. Before selection, use separate protocol outcomes
for admission, routing, parsing and body intake. Retain the selected operation
and the actual parsed conditions across buffered and streaming workers.

Give the owner of each transition a private constructor for the result it can
produce. Narrow shared semantic causes only at boundaries that have the required
facts. Do not let callers supply a stage tag, a renderer identity or a broader
error set. Use exhaustive matches so adding a cause or request kind requires a
decision by its consumers. Keep shared helpers independent of S3 wire codes.

## Rendering Boundaries

Keep raw S3 error construction private to the renderer, including access from
sibling HTTP modules. Map a typed outcome once to ordinary XML, headers only,
an item result or an embedded error. Preserve the exact status, message, XML
declaration, resource and argument fields, IDs, semantic headers and framing.
Once HTTP 200 is committed for copy, part copy or multipart completion, the
operation can still finish its open result body with success XML or an embedded
error. A committed GET body can only complete or abort. Neither state permits
replacing the HTTP status or appending a second document.

The compiler can restrict who constructs an outcome. It cannot determine which
bytes arrived, whether a condition holds, whether storage published a command
or when the transport flushed. Keep those observations and their diagnostics.
Genuine unexpected failures use opaque `InternalError` before commitment.
After commitment, use the operation's embedded channel where applicable and
still writable, otherwise terminate the stream. Remove debug panics and
production fallbacks whose sole purpose was to catch an impossible type combination.

## Smithy Baseline And AWS Extensions

Keep the pinned S3 model, offline manifest generator and applicability annotations
as test inputs. An empty modeled error set (for example DeleteObject) leaves
protocol and AWS behavior to be established independently. Preserve unsupported
capability annotations and the two protocol-only identities.

For a changed mapping, record the request facts and independently expected
status, headers, body and channel in an executable case. Distinguish local
framing or injected faults from observed AWS behavior. An AWS assertion that
accepts both 400 and 200 cannot establish the channel. Use the relevant selected
AWS test to resolve ambiguity. A reference to a test function is useful for
navigation but cannot prove what that function asserts.

## Stage-Bound Cause-To-Wire Matching

Use the [S3 error handling guide](../guides/s3-error-handling.md) when narrowing
internal results. A stale snapshot can require another inspection. A retryable
error alone says nothing about whether publication occurred.

**Resolve publication knowledge before mapping a write failure.** Preserve
the order in [the core execution mapper](../crates/server-core/src/error/execution.rs).
Pressure and competing mutation evidence can coexist with an uncertain outcome.

1. If the exact command is confirmed published, return its committed result.
   Never reevaluate its condition.
2. `OutcomeUnconfirmed` and `RecoveryOwned` take precedence over pressure,
   conflict and retry exhaustion. Preserve their distinct causes, exact-command
   recovery, reservations and cleanup ownership. For ordinary PUT retain the
   existing opaque `InternalError`/500 policy. Neither 409 nor 503 is admissible.
3. Only then consider the causes below. Ordinary PUT requires explicit
   `PublicationExcluded` plus matching conditional mutation evidence for 409.
   `Unspecified` proves neither exclusion nor permission to clean up. It can
   still accompany independently established pressure, such as admission failure.

| Evidence at the producer | Ordinary pre-commit result |
| --- | --- |
| Admission, queue, lock, capacity or retry-work exhaustion attributable to pressure | `SlowDown`/503, including pressure on conditional requests |
| Positively identified conflicting conditional mutation | `ConditionalRequestConflict`/409 where supported by this operation |
| Proven resource conflict with an operation-specific contract | `OperationAborted`/409 where supported, including applicable tagging cases. Do not manufacture this cause for ordinary PUT. |
| Evaluated false precondition | `PreconditionFailed`/412 or the applicable read result such as 304 |
| Corruption, invariant failure or unclassified transport, database or storage fault | Opaque `InternalError`/500 before commitment |

A stage alone cannot determine precedence. Where a prerequisite matters, let
its successful result enable the next operation or resolve competing candidates
together. Keep the AWS matrices for non-linear cases such as upload existence,
XML, part order, ETag, checksum, conditions and expected size on completion.

## Acceptance Checks

- **Type boundaries.** Use compile-fail cases at the relevant caller boundary
  to show that an unconditional write cannot produce a conditional conflict,
  GET cannot choose multipart XML, and a committed body cannot replace headers.
  Check that the intended type or visibility rule causes the failure. An
  inaccessible parent module alone proves little about sibling callers.
- **Request identity.** The [conversion regression](../crates/server-http/src/http/contracts/transport/tests/lifetime/conversion.rs)
  supplies a stale ID *before* rendering. Private response fields alone cannot
  prevent this. Keep both flush and cancellation cases until compile-fail tests
  show callers cannot substitute another request's IDs or contract at either
  boundary. Verify that XML, HTTP headers and trace diagnostics agree for two
  concurrent requests with distinct IDs.
- **Dispatch and wire.** Run through the real dispatcher with conditional and
  unconditional buffered PUT, streaming PUT including durable finalization,
  and GET. Cover malformed URI, protocol admission and STS separation. Check
  304, 400, 404, 409, 412, 503 and genuine 500 outcomes with literal headers
  and bodies, including HEAD suppression, CORS and a single close decision.
- **Embedded errors.** For each of CopyObject, UploadPartCopy and
  CompleteMultipartUpload, exercise a pre-commit failure, a successful 200
  and a 200 containing an error through the production HTTP path. Assert the
  status, headers and entire XML body independently for each case, before any
  retry. The [retry helper tests](../crates/s3-tests/src/helpers.rs) use
  synthetic responses and cannot establish what the server sends.
- **Mutation and recovery.** Exercise admission, lock and retry pressure,
  same-ETag competing generations, tag-only invalidation and physical faults.
  Verify original causes, readback, session and shard cleanup. For both PUT
  modes, test `OutcomeUnconfirmed` and `RecoveryOwned` separately with
  concurrent pressure or mutation evidence. Assert 500 and verify that the
  recovery owner retains reservations until authorized settlement. Check
  confirmed success without reevaluation. When publication is excluded,
  distinguish conditional conflict (409) from pressure (503).
  A 500 gives no guarantee that a write did not occur.
- **Lifetime.** Use deterministic barriers for unread-body rejection, worker
  panic, detached work, conversion failure, preflight corruption, partial GET
  delivery, verified EOF, cancellation and drop. For GET, preserve the barrier
  before subsequent reads until successful headers and nonempty payload have
  reached the transport and flushed. Check that admission and diagnostics survive
  through transport and worker completion. A committed GET failure must abort
  without a replacement status or XML body.
- **Validation.** Run the independent storage boundary check, relevant compile-fail
  doctests and focused regressions. Use only the relevant AWS tests for changed
  behavior. Finish with `cargo fmt --all -- --check`, then
  `cargo clippy --all-targets --all-features -- -D warnings`, then
  `cargo nextest run` under the repository's load and same-user rules.

## Completion Criteria

A path is migrated when its producer results and response ownership enforce the
relevant distinctions, the legacy route is gone for that path, and independent
tests cover observable outcomes and precedence. Report progress by operation,
body mode and channel, with any unverified AWS cases explicit.

The stream is complete when dispatch exhaustively covers every effective S3
kind and pre-operation path, all five response channels have dedicated tests,
and the last generic S3 error path and runtime permission table are removed.
The source scanner and response fingerprinting must be gone in slice 1.

## Existing Regression Tests

These tests exercise the current paths. Preserve the behavior as the interfaces
change. File names below are search hints, with the `error_contracts` suites
covering the production entry points.

| Source consumer group | Owner/profile/channel | Runtime evidence |
| --- | --- | --- |
| `Contract::selected`, dispatcher receipt, buffered `handle`/`put`/`get` | Actual effective PutObject/GetObject selection; checked Authentication/Admission/Validation/Execution; ordinary XML or checked empty 304 | `error_contracts{,_conditions,_write_conditions,_cors,_admission,_pressure,_mutation,_mutation_retry,_publication,_recovery,_shard_failures}.rs` |
| Streaming preparation and `serve` ordinary PUT preparation/session/append/finalize helpers | Selected ordinary PUT streaming body mode; preparation's checked Authentication/Admission/Validation consumers, RequestBody, Execution or actual Worker failure; ordinary XML | `error_contracts_{preparation,request_workers,stream_pressure,write_conditions,recovery,shard_failures}.rs` |
| `mapped`/`execution` and source selectors | Private checked authority, retained cause/publication/evaluation; ordinary XML/empty 304, legacy compatibility separately bounded | contract tests plus the producer cases above; existing conditional/region/chunk AWS oracles remain compatibility evidence only |
| Priming, outgoing body/transport, conversion helpers | GetObject OutgoingPreflight versus irreversible CommittedBody; ordinary XML before commit, AbortStream after commit; ResponseConversion and intentional HEAD suppression distinct | `error_contracts_{workers,head}.rs`, `contracts/transport/tests/lifetime/{conversion,detached,request_worker}.rs` and transport tests |
| Preselection intake and buffered dispatcher route rejection | Neutral Protocol Admission/Routing/RequestParsing/RequestBody; explicit sources, ordinary XML; actual router classification is not an operation receipt | `error_contracts_{admission,protocol}.rs`; protocol tests run the actual production connection/handler and both final flush/cancel paths |
| Direct PUT owner and nested budget-returning helpers | Actual budget/observation retained; caller cleanup before exclusion/sticky mutation; uncertain or installed outcomes retain their exact-command owner | `error_contracts_{mutation_retry,abandonment,publication,recovery}.rs`, selected storage direct PUT/command recovery regressions |

## Working Rendering Inventory

The tables below are the **original 2026-10-28 discovery notes**. Use them to
find discriminators, rendering differences and cases for future migrations.
The first section of this plan gives current implementation status. Symbols
are relative to `crates/server-http/src/http/` unless stated otherwise.

### Effective operation discriminators

`router::route` owns method, path, raw query-key presence and `list-type=2`
selection, including precedence when several query keys are present. It validates
bucket names and decoded object keys before producing an operation. Failed routing
therefore needs a pre-operation protocol contract, not a guessed operation.

`S3Operation::effective_request_kind` in `operation.rs` exhaustively classifies
routed S3 operations. The remaining operation discriminators are **presence** of
`x-amz-copy-source` on routed PutObject and UploadPart. Empty and malformed values
still select CopyObject and UploadPartCopy; value parsing is validation, not
classification. Query-selected tagging, ACL, retention, and legal-hold operations
are not overridden by this header. UploadPart can be selected by `partNumber`
without `uploadId`, so missing-upload-ID errors retain the copy distinction.

Route aliases are explicit: ListObjectsV1 → ListObjects, bucket object-lock →
Get/PutObjectLockConfiguration, bucket public-access-block → Get/Put/DeletePublicAccessBlock,
and Get/PutBucketLifecycle → Get/PutBucketLifecycleConfiguration.

**POST Object is also protocol-only**, not just OPTIONS. It is the S3 REST
multipart/form-data browser upload surface and has no Smithy PostObject operation.
Both protocol-only identities carry AWS protocol-document references. These are
identity provenance only, not evidence for every allowed wire error.

Trusted endpoint routing (`route_service`) additionally selects S3 Control. STS is
selected by the trusted listener. Neither is an S3 Smithy operation and neither
should be silently put into the S3 error contract. Their existing dedicated
renderers must remain separate. Local debug endpoints are not S3 protocol surfaces.

### Rendering boundaries

| Boundary / symbols | Original exit | Behavior to consider |
| --- | --- | --- |
| `serve::handle`: request admission before routing | `error_with_ids(SlowDown)` | Pre-operation protocol/admission failure; cannot require an operation identity yet. |
| `serve::handle`: streaming route selection, request construction, chunked-mode parsing, body collection, worker join failure | Direct `error_with_ids`, generic InternalError fallback | Distinguish routing, validation, request-body, and internal worker failure. Retain service family where known. |
| `HttpFrontend::handle_s3_request` / `handle_service_request` in `mod.rs` | Route/auth errors, generic dispatch errors | Central contract-aware boundary; preserve region hints, CORS enrichment, request IDs and HEAD body suppression. |
| `handle_options_request` | Generic errors, forbidden, CORS-specific XML | Protocol-only preflight contract, including missing origin/method, missing bucket/config, unmatched rules. |
| `dispatch_routed_on_admitted_route` | Mostly `Result<S3Response, ServerError>` | Execution and validation failures currently share one result; stage evidence must originate at transitions, not at rendering. |
| Conditional branches in frontend dispatch | `not_modified`, `precondition_failed_with_ids`, delete-marker response/header amendments | Explicit headers-only / conditional shapes; not all non-success responses go through generic error rendering. |
| `dispatch_delete_objects` → `S3Response::delete_objects` → `xml::delete_objects_result_xml` | HTTP success with per-entry errors | Validate each item's cause and wire identity separately from whole-request failures; quiet mode does not suppress item errors. |
| CompleteMultipartUpload dispatch arm | `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` returned as Rust **Ok responses**, with HTTP 404/400 and chunked XML | Specialized pre-commit 4xx renderers that bypass the `Err` boundary, not errors embedded after successful HTTP headers. Preserve existing statuses, precedence matrix and framing. |
| CopyObject, UploadPartCopy and CompleteMultipartUpload embedded errors | The completion constructors above cover pre-commit 4xx only. | Implement and test the HTTP 200 error body separately for each operation. |
| `prepare_streaming_{post_object,put,part}` | ServerError returned to async serve workers | Bind effective identity and authoritative preparation/auth/validation stage before worker handoff. |
| `serve::handle_streaming_{post_object,put,part}`, `presigned_streaming_body_error`, session/append/ingest helpers | `error_response` / `internal_error_response` before response commit | Request-body, durable execution, policy/authentication and checksum failures need distinct stage ownership. |
| `finish_streaming_prepare_failure`, `finish_streaming_post_rejection`, `finish_streaming_rejection_bounded` | Render then bounded drain / connection-close selection | Preserve rejection response while retaining unread body; draining failure must not replace a selected error. |
| `finalize_streaming_{post_object,put,part}` | Final success or generic error | Execution result before committing HTTP headers, not committed-response streaming. |
| `s3_response_to_hyper` in `mod.rs` | GET read worker, internal response-building fallbacks | Response construction remains pre-commit; read-worker failures delivered to the response body are a separate channel. |
| `S3HyperBody::poll_frame` | Emits diagnostic and yields `Err(ServerError)` | Committed-response transport abort; never substitute an HTTP 500/XML body. |
| `S3HyperBody::drop`, read-worker channel closure | Completion/drop diagnostics and cancellation | Retain operation context until termination; distinguish successful EOF, worker failure and client cancellation. |
| `response_to_hyper_with_request_body`, lingering-close transport in `serve.rs` | Retains unread incoming body through response, then shuts down/drains socket | Transport lifecycle, not a new S3 renderer; preserve delivery of already selected response. |

### Raw constructors and exact-shape ownership

`response::S3Response::client_error_response_with_ids` is the large generic shape
selector. Public `error` and `error_with_ids` wrap it; public specialized constructors
bypass it. `client_error_message`, `ServerError::{s3_error_code,http_status}` in
`crates/server-core/src/error.rs`, and `xml.rs` together define public identity today.
Do not derive a future identity from code/status alone.

Specialized constructor families to bring behind the rendering module:

- `precondition_failed_with_ids`, `not_modified`,
  `head_delete_marker_method_not_allowed`, `head_bucket_region_redirect`;
- all `complete_multipart_*` error constructors listed above;
- `cors_bucket_not_found`, `cors_not_enabled`, `cors_request_not_allowed`,
  `forbidden`, `forbidden_with_ids`;
- DeleteObjects per-entry XML serialization;
- generic error XML helpers and exact-shape variants in `xml.rs`, including
  missing upload ID, copy range/preconditions, encryption context, argument fields,
  XML declaration differences, HostId/Resource omission, chunked versus fixed body.

Separate-service constructors: `s3_control_*`, `outer_empty_bad_request`, and
`sts_error`. Keep their service-specific behavior while removing any S3-family
fallback that loses service provenance. `sts.rs` has its own `into_response` path.

### Renderer and selector worklist

“Covered” records the specific serialization fixture available at the time.
A row can group several profiles with different causes, precedence or XML.
The five completion fixtures cover pre-commit errors only. The later GET abort
and PUT conflict tests are listed [above](#existing-regression-tests).

| Family / explicit selector or entrypoint | Original serialization evidence | Follow-up identified then |
| --- | --- | --- |
| `no_such_bucket_error_xml`; `no_such_key_error_xml` | Covered: ListObjectsV2 missing bucket only; pending: missing key/delete marker | Other bucket profiles; ObjectNotFound/DeleteMarkerHit and masking; runtime contracts |
| `invalid_argument_error_xml`, `_no_decl`, `invalid_part_number_error_xml` | Covered: ordinary/copy missing upload ID and invalid part numbers, PutObject SSE-C missing key/MD5 | InvalidArgumentValue, InvalidSseCustomerKeyMd5, MissingSseCustomerAlgorithm and every other argument/profile assignment |
| `put_multipart_upload_method_not_allowed_error_xml` | Covered: pre-operation missing partNumber 405 | Protocol context and Allow preservation |
| `no_such_upload_error_xml`; five `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` constructors/XML helpers | Covered in scoped fixtures | Remaining ordinary operation/profile assignments and all specialized dispatch exits; these are pre-commit 4xx |
| `error_xml_with_host_id` selector variants | Covered: InvalidRedirectLocation, selected InvalidRequestHostId initiation causes, MalformedXML, SSE-C blocked cause (special inline XML); pending: AnonymousApiAccessDenied, BlockPublicPolicyAccessDenied, generic AccessDenied/ObjectLockProtectedAccessDenied and auth access denial, InvalidPolicyDocument, IncompleteBody, MissingContentLength, MalformedTrailerError, IllegalVersioningConfiguration | Split every variant/profile even when helper/code is shared; close full body/header/provenance and runtime mapping |
| `error_xml_with_region`; WrongRegion inline shape | Pending | Header-credential region, WrongRegion and region-hint/header behavior |
| `error_xml_with_bucket_namespace`; `namespace_header_error_xml` | Covered: CreateBucket account/region mismatch, missing namespace header and two namespace-header conflicts | Other name/header/body profiles and validation ownership |
| `invalid_encryption_algorithm_error_xml` | Covered: PutObject wrong SSE-C algorithm | Other operations and profiles |
| `no_such_bucket_policy_error_xml`; `no_such_public_access_block_error_xml` | Covered: GetBucketPolicyStatus no policy; pending: public access block | Other policy profiles and missing-configuration contracts |
| `invalid_range_error_xml`; `upload_part_copy_invalid_range_error_xml` | Covered: GET unsatisfiable range and UploadPartCopy source range | Remaining range/profile assignments and precedence |
| `precondition_failed_error_xml`; `upload_part_copy_precondition_failed_error_xml`; `precondition_failed_with_ids`; `conditional_request_conflict_error_xml` | Covered: GET If-Match and UploadPartCopy source If-Match; pending: conditional conflict | Conditional/unconditional barriers and mutation profiles; aliases confer no permission |
| `not_modified` | Covered: GET If-None-Match 304 | Dispatcher-owned profile and headers-only channel enforcement |
| `key_too_long_error_xml`; `delete_objects_key_too_long_error_xml` | Covered: pre-operation PUT key length; pending: DeleteObjects shape | Route scope and per-entry versus whole-request assignments |
| `metadata_too_large_error_xml` | Covered: detailed PUT redirect metadata overflow, exact local max-first plus two accepted AWS orders | Generic metadata overflow and remaining request profiles |
| `request_header_section_too_large_error_xml`; MaxMessageLengthExceeded inline shape | Pending | Size fields, status/headers, operation/protocol profiles |
| ChecksumDigestMismatch, XAmzContentSHA256Mismatch and PresignedStreamingContentSHA256Mismatch inline shapes; DuplicateChecksumHeader | Covered: inline CRC32 PutObject BadDigest; pending: other listed selectors | Algorithm/body modes, request-body ownership, diagnostics and exact checksum fields |
| `complete_multipart_missing_part_checksum_error_xml`; `complete_multipart_checksum_header_invalid_error_xml` | Covered: scoped missing SHA256 part checksum/malformed header bodies | Exact external envelope/channel still unresolved (oracle accepts 400/200); runtime mapping |
| `complete_multipart_expected_size_header_invalid_error_xml`; `complete_multipart_if_none_match_not_implemented_error_xml`; CompleteMultipartTooManyParts, CompleteMultipartEmptyIfMatch, DeleteObjectEmptyIfMatch | Pending | Distinct messages/fields/profiles and precedence |
| `malformed_policy_error_xml`; `invalid_tag_error_xml`; InvalidTaggingHeader | Pending | Detail/argument fields and individual operation profiles |
| `headers_not_signed_error_xml`; `presigned_request_expired_error_xml`; `request_not_yet_valid_error_xml`; `signature_does_not_match_error_xml`; `invalid_access_key_error_xml`; `invalid_token_error_xml`; `expired_token_error_xml` | Pending | UnsignedHeaders, PresignedRequestExpired, RequestNotYetValid, SignatureMismatch, UnknownAccessKey, UnexpectedSecurityToken and ExpiredSessionToken; auth stage and diagnostics |
| Auth MissingQueryParam/InvalidQueryParam, MalformedAuthComponents/MalformedSignedHeaders, InvalidHeaderCredentialService, DuplicateAuthorizationHeader, MultipleAuthMechanisms; query/scope region/service inline shapes | Pending | Every individual auth selector, request credential mode and semantic header/body field; no common-auth wildcard |
| HeaderNotImplemented, QueryParameterNotImplemented, InvalidManagedEncryptionReadHeader, InvalidVersionId | Pending | Individual header/query/version profiles and specialized field sets |
| `invalid_chunk_size_error_xml`; UnsupportedStreamingToken; PresignedStreamingIncompleteBody | Pending | Incoming body failure points, fields and retained preparation context |
| PostPolicyAccessDenied, PostPolicyConditionAccessDenied, PostObjectNoAccessKeyPresented, PostObjectHeaderAuthUnsupported | Pending | REST POST Object protocol contract, policy/auth distinctions and streamed rejection |
| `cors_bucket_not_found`, `cors_not_enabled`, `cors_request_not_allowed`; `cors_preflight_error_xml` | Covered: three scoped ordinary S3 OPTIONS cases | Other requested methods/headers/paths, missing Origin/method, dispatcher ownership |
| `forbidden`, `forbidden_with_ids`; `head_delete_marker_method_not_allowed`, `head_bucket_region_redirect` | Pending | Alias ownership, empty/HEAD suppression, region and delete-marker amendments |
| `delete_objects` → `delete_objects_result_xml` per-entry serialization | Pending | Item cause/shape mapping, partial success, quiet mode; distinguish whole-request errors |
| Generic `client_error_response_with_ids` fallback → `error_xml`; wrappers `error`, `error_with_ids`, `client_error_message`, ServerError code/status methods | Pending | Enumerate every fallback ServerError/AuthError member and message/status subcase, including OperationAborted, SlowDown/Retry-After, sanitization and InternalError; eliminate permissive fallback on migrated paths |
| `s3_response_to_hyper`, S3HyperBody worker / `poll_frame` / `drop` | Pending | Pre-commit construction failures versus committed abort, EOF and cancellation identities/context |
| HTTP 200 embedded errors for CopyObject, UploadPartCopy and CompleteMultipartUpload | Pending | Check the full response for each operation before retries. The five pre-commit completion fixtures cover a different channel. |
| `s3_control_*`, `s3_control_error_xml`, `s3_control_signature_does_not_match_error_xml`, `outer_empty_bad_request`, `sts_error`, `sts::into_response`; local debug endpoints | Unsupported by S3 contract scope | Preserve dedicated service/protocol provenance and prevent S3 fallback; no claim that these services are unsupported |

## Historical Serialization Evidence

<details>
<summary>Original fixture scope and AWS observations from 2026-10-28</summary>

These notes preserve the qualifications on each observation. References to
future work here predate the implementation slices above.

- Added exhaustive route-to-effective-operation classification, explicit Smithy
  aliases, copy-source header refinement, and protocol references for OPTIONS and
  REST POST Object (which also has no Smithy operation).
- Added tests for unique Smithy names, copy-header presence including invalid/empty
  values, query-selected operation precedence, and protocol-only classification.
- Recorded the initial [working rendering inventory](#working-rendering-inventory),
  including specialized responses returned as `Ok`, per-entry errors and committed
  response aborts. No wire behavior changed.
- Imported the complete pinned S3 Smithy source with hash and upstream license,
  an offline generator, and the generated operation/error manifest under
  `crates/server-http/tests/fixtures/s3-smithy/`. Independent Rust tests recompute
  the manifest and prove every effective Smithy identity maps to a unique operation
  in the pinned service. No production dependency or runtime artifact was added.
- The manifest preserves missing status traits and empty error sets rather than
  inventing wire semantics. It contains all 112 modeled service operations,
  including unrouted ones; applicability is not inferred from membership.
- Annotated all 17 modeled errors attached to routed Smithy operations in
  `tests/fixtures/s3-smithy/applicability.json`: applicable cases retain profile
  qualifications, while archived-tier and append/session capabilities are
  explicitly unsupported. Tests require exact coverage without duplicate/stale
  entries and check source/test reference anchors. These are reviewed applicability
  claims, not AWS-oracle evidence or runtime contracts.
- Started the exact-renderer inventory with separate UploadPart and UploadPartCopy
  missing-uploadId shapes in `tests/fixtures/s3-error-renderers/`. Independent literal
  snapshots pin declaration/message/argument/resource/header differences and IDs;
  both existing relevant AWS oracle matrices passed. Local streaming framing is
  explicitly distinguished from oracle-verified semantics, and inventory identities
  are not yet the production `S3WireErrorKind` type.
- Extended the inventory with distinct ordinary/copy invalid-partNumber renderers,
  dynamic echoed argument templates and successful ordinary/copy AWS matrices.
  Shared tests pin all four shapes; separate local-only escaping/injection
  regressions do not claim AWS evidence for arbitrary rejected values.
- Added the missing-partNumber 405 renderer as an explicitly pre-operation protocol
  shape, not a Smithy or routed protocol-only operation. Tests render the actual
  route rejection, pin Allow/Method/ResourceType and full XML/ID semantics, and
  require both ordinary/copy oracle references. Both AWS part-number matrices
  passed again; no runtime contract or precedence enforcement is claimed.
- Added distinct ordinary and CompleteMultipartUpload NoSuchUpload renderer
  snapshots, scoped to the upload-ID matrix's wrong-key cases. The ordinary
  declaration-bearing shape covers AbortMultipartUpload/ListParts/UploadPart;
  completion's declaration-free shape is a specialized pre-commit HTTP 404, not a
  successful-response embedded error. Model membership (Abort only in this scope),
  IDs, channel/entrypoint and local escaping are checked; the AWS matrix passed.
- Added InvalidPart/InvalidPartOrder/EntityTooSmall completion constructor snapshots
  with distinct field sets, messages, quote normalization, decimal values and IDs.
  All three AWS shape tests passed, but accept either expected 400 or embedded-error
  200: inventory channel/status claims are explicitly local-constructor scoped,
  not proof of an observed/exhaustive AWS envelope. Successful-response embedded
  errors remain separate work. Multi-field literal expansion is non-recursive;
  injection/quote/numeric-extreme cases are local formatting checks only.
- Added declaration-bearing/declaration-free MalformedXML shapes, scoped to a
  missing-wrapper PutBucketTagging request and an active-upload malformed completion.
  A new tagging integration oracle checks full status/body/semantic headers (not
  just body fragments); it and the upload-ID matrix passed against AWS, with strict
  400 assertions for these cases. Local parser reasons never enter either body;
  generic MalformedXMLNoDecl equivalence is recorded as a local shape alias only,
  not an operation/channel assignment.
- Added cause-specific checksum shapes: inline CRC32 PutObject digest mismatch
  (BadDigest), missing SHA256 completion part checksum and malformed completion
  checksum header (distinct InvalidRequest messages). All three relevant AWS tests
  passed. The misleadingly named completion mismatch test sends a malformed header,
  so no completion BadDigest profile is inferred. Both completion tests accept
  400/200 envelopes; local ordinary-error rendering/channel and oracle-body claims
  remain separate. Local XML-text escaping and numeric-edge checks do not expand
  algorithm/header request profiles or error precedence.
- Added UploadPartCopy source-range InvalidArgument/400 and source-If-Match
  PreconditionFailed/412 shapes with exact argument/condition fields and casing.
  Both strict-status AWS shape tests passed. Local contrast tests keep them distinct
  from generic InvalidRange/416 and declaration-bearing PreconditionFailed, but do
  not claim runtime leak prevention. Copy-source classification and local escaping/
  numeric-edge checks do not expand CopyObject/other-condition/authorization profiles.
- Added GetObject conditional PreconditionFailed/412 and headers-only NotModified/304
  identities. The latter has an empty body and no serialized S3 code, plus exact
  ETag/Last-Modified/wire-ID headers. The strict 304/412 AWS conditional shape test
  passed. Local tests pin the generic/explicit 412 constructor alias, condition
  escaping, 304 no-stream/no-body conversion and literal date/ETag preservation,
  without claiming broader PUT/other-condition or unconditional allowed-error sets.
- Added GetObject unsatisfiable-range InvalidRange/416 with declaration-bearing
  XML, RangeRequested/ActualObjectSize and no Content-Range or Resource. The strict
  AWS range shape test passed for bytes=5000-6000 on a ten-byte object. Local
  snapshots pin full HTTP conversion, field escaping, numeric extremes and
  non-recursive marker handling; these do not expand parser/request profiles or
  establish range-versus-condition precedence. Inventory now has 20 identities
  (19 streaming XML shapes and one empty non-streaming 304).
- Added ListObjectsV2 missing-bucket NoSuchBucket/404 with declaration-bearing
  XML and BucketName, without Resource or region redirect headers. The strict AWS
  shape test passed for a fresh never-created bucket with list-type=2. Local tests
  pin complete HTTP conversion, supplied IDs, name escaping and opaque markers,
  and the specific modeled operation/error relationship. Neither shared constructor
  use nor model membership grants other operations/profiles this shape or proves
  precedence. Inventory now has 21 identities (20 streaming XML and one empty 304).
- Added PutObject oversized-key KeyTooLongError/400 with declaration-bearing XML,
  decimal Size/MaxSizeAllowed and no Resource or echoed key. The strict AWS shape
  test passed for a 1025-byte ASCII key and one-byte body. This is a pre-operation
  route-validation failure associated with a PutObject request, not a selected
  runtime operation context. Local tests pin the route rejection, full constructor
  response, numeric edges and the declaration distinction from DeleteObjects;
  they do not expand Unicode/other-operation profiles or enforce precedence.
  Inventory now has 22 identities (21 streaming XML shapes and one empty 304).
- Added GetBucketPolicyStatus NoSuchBucketPolicy/404 with declaration-bearing XML,
  BucketName and exact semantic headers, scoped to a newly created owned bucket
  without a policy. The strict AWS shape test passed. Local HTTP-conversion,
  supplied-ID, escaping and opaque-marker snapshots complement the oracle; the
  pinned model has no errors for this operation, so this is an observed extension,
  not evidence for GetBucketPolicy or broader missing-bucket/authorization profiles.
  Inventory now has 23 identities (22 streaming XML shapes and one empty 304).
- Added PutObject website-redirect system-metadata overflow MetadataTooLarge/400
  inventory. AWS probes exposed MaxSizeAllowed-before-Size ordering, unlike the
  historically passing Size-first expectation. With user approval, corrected the
  shared detailed renderer to MaxSizeAllowed first and kept the local snapshot
  exact; the external tests accept only these two adjacent-field orders, with
  all other body/header details strict. This is one local identity with two accepted
  external serializations, documented in guides/aws-compatibility.md. The scoped
  redirect header totals 2049 bytes including its name against a 2048-byte limit;
  local parser/constructor tests pin this cause, IDs, numeric edges and the
  generic-vs-detailed field-set distinction, not other profiles or precedence.
  Relevant user/system/redirect AWS checks cover the shared helper correction.
  Inventory now has 24 identities (23 streaming XML shapes and one empty 304).
- Added distinct PutObject SSE-C missing-key and missing-key-MD5 InvalidArgument/400
  identities. Both strict AWS shape tests passed for HTTPS requests to SSE-C-enabled
  owned buckets with AES256 and exactly the scoped key or MD5 header absent. Local
  snapshots pin full declaration-bearing XML, cause-specific messages, the shared
  ArgumentName (without ArgumentValue/Resource), semantic headers and supplied IDs.
  Field-completeness checks complement the constructor snapshots without claiming
  full parsing, transport/bucket-policy ordering or multi-invalid-input precedence.
  No blocked-SSE-C, wrong-algorithm, missing-algorithm or other-operation profiles
  are inferred. Inventory now has 26 identities (25 streaming XML and one empty 304).
- Added PutObject SSE-C wrong-algorithm InvalidEncryptionAlgorithmError/400,
  scoped to HTTPS PUT into an owned SSE-C-enabled bucket with customer-algorithm
  aws:kms and a valid test key/matching MD5. The strict AWS shape test passed.
  Independent literal snapshots pin declaration-bearing XML, fixed message,
  ArgumentName/ArgumentValue, no Resource, full semantic headers and two supplied
  ID pairs through HTTP conversion. Escaping, empty-value and marker-shaped-value
  cases are local constructor evidence only, not additional AWS request profiles.
  The error is absent from the pinned PutObject modeled errors; no missing-algorithm,
  blocked-SSE-C, other-operation or multi-invalid-input precedence is inferred.
  Inventory now has 27 identities (26 streaming XML and one empty 304).
- Added PutObject default-blocked SSE-C AccessDenied/403, scoped to HTTPS PUT
  into a newly created owned bucket with AES256 and a valid key/matching MD5.
  The strict-status AWS shape test passed; its caller-principal text is variable
  (`{any}`), not an oracle-pinned principal identity or syntax. Literal local
  snapshots pin the cause-specific Message, supplied principal/action/resource,
  declaration, no Resource/argument elements, exact semantic headers and two ID
  pairs through HTTP conversion. Local field escaping preserves Message quotes;
  empty/marker-shaped fields and generic AccessDenied contrast are constructor
  evidence only. Authorization-stage attribution follows the local coordinator
  blocked-encryption check, not an AWS ordering observation or runtime context.
  AccessDenied is absent from the pinned PutObject modeled errors; no other
  operation, explicit-block configuration or multi-invalid-input precedence is
  inferred. Inventory now has 28 identities (27 streaming XML and one empty 304).
- Added four CreateMultipartUpload InvalidRequest/400 checksum-configuration
  identities: CRC32 with invalid type INVALID, COMPOSITE without an algorithm,
  CRC64NVME/COMPOSITE and SHA256/FULL_OBJECT. Each strict AWS shape test passed
  for authenticated empty-body POST object?uploads into a newly created owned
  bucket. Independent literal snapshots pin the distinct fixed messages,
  declaration-bearing XML with HostId but no Resource/argument fields, exact
  semantic headers and two supplied ID pairs through HTTP conversion. The local
  dispatcher selects InvalidRequestHostId for these validation causes; constructor
  contrasts prevent treating Resource-bearing InvalidRequest as a shape alias.
  These are initiation-time ordinary 400s, not completion or embedded-result
  channels. InvalidRequest is absent from the pinned CreateMultipartUpload modeled
  errors. No other algorithm/type combination, body profile, precedence or runtime
  allowed-error set is inferred. Inventory now has 32 identities (31 streaming
  XML and one empty 304).
- Added CreateBucket MissingNamespaceHeader/400 for an authenticated create
  request with an account-regional name using the caller account/endpoint region
  suffix and no x-amz-bucket-namespace header. The existing oracle's regional
  create helper supplies the request body; its strict 400/full-body/semantic-header
  assertion passed on AWS and locally. Independent local literals pin the fixed
  Message and Header element, declaration, HostId, absence of Resource/HeaderValue
  and two supplied ID pairs through HTTP conversion. Local streaming/framing is
  not an AWS observation. The CreateBucket dispatcher calls parse_bucket_namespace,
  which selects this cause for a recognized account-regional name with the header
  absent; validation-stage attribution is local inspection, not runtime context or
  AWS ordering proof. The pinned CreateBucket/service modeled sets lack this
  specific code, not all errors. Other namespace causes, regions/body profiles,
  multi-invalid-input precedence and runtime allowed sets remain unassigned.
  Inventory now has 33 identities (32 streaming XML and one empty 304).
- Added two distinct CreateBucket InvalidNamespaceHeader/400 identities: ordinary
  name with x-amz-bucket-namespace=account-regional (bucket echoed in Header,
  no HeaderValue), and account-regional name with global (fixed Header=global,
  bucket echoed in HeaderValue). Both existing strict-400/full-body/semantic-header
  AWS oracles passed, using generated names and the regional create-body helper;
  the corresponding local endpoint tests passed too. Independent literal snapshots
  pin their different fixed messages, declaration, HostId, no Resource, exact
  semantic headers and two supplied ID pairs through HTTP conversion. Escaping,
  empty values and marker-shaped echoed names are local constructor checks only,
  not valid-name AWS profiles or dispatch proof. Local validation attribution
  follows validate_create_bucket_namespace for the ordinary-name/account-regional
  cause and parse_bucket_namespace for the account-regional-name/global cause;
  this is not runtime stage enforcement or AWS ordering evidence. The pinned
  CreateBucket/service modeled sets lack InvalidNamespaceHeader specifically.
  Other namespace causes, regions/body profiles, multi-invalid-input precedence
  and runtime allowed sets remain unassigned. Inventory now has 35 identities
  (34 streaming XML and one empty 304).
- Added two CreateBucket InvalidBucketNamespace/400 identities, for mismatched
  account and region suffixes with x-amz-bucket-namespace=account-regional. The
  scoped existing AWS oracles passed strict 400/full-body/semantic-header assertions:
  generated names use the alternate account/endpoint region for the account case,
  and caller account/wrong region for the region case, with the regional create-body
  helper. The two local endpoint tests passed as well. Independent literal
  snapshots pin the distinct Message templates and echoed BucketNamespace,
  declaration, HostId, no Resource/Header/HeaderValue, exact semantic headers and
  two supplied ID pairs through HTTP conversion. Sample account/region/name values
  are supplied locally, not fixed AWS oracle values or proof of coordinator message
  composition. Local empty/escaped/marker-shaped inputs are constructor evidence
  only; this specialized renderer field-escapes both Message and BucketNamespace
  (double quotes escaped, apostrophes preserved), unlike text-escaping renderers.
  Validation attribution follows local validate_create_bucket_namespace inspection,
  not AWS precedence or runtime context/enforcement. InvalidBucketNamespace is
  specifically absent from the pinned CreateBucket/service modeled errors. The
  separate cross-account existing/missing-name masking test is not assigned to
  these profiles; other regions/body profiles, multi-invalid-input precedence and
  runtime allowed sets remain unassigned. Inventory now has 37 identities
  (36 streaming XML and one empty 304).
- Added three ordinary S3 protocol-only CorsPreflight AccessForbidden/403
  identities: missing bucket, CORS not enabled, and request not allowed. Independent
  complete literals pin each fixed Message (including AWS's `evalution` spelling),
  Method, ResourceType=BUCKET, declaration, HostId, no Resource, complete semantic
  headers and two supplied ID pairs through HTTP conversion. The existing scoped
  AWS oracles and local endpoint tests passed: unsigned bucket OPTIONS with
  Origin=https://example.com and requested GET for existing/missing alternate-account
  account-regional names, and Origin=http://other.com/requested GET against a bucket
  allowing http://example.com/GET for the converged no-origin-match case. These
  are not evidence for every no-rule-match cause, other requested methods, object
  paths, other naming/existence profiles, or absent required headers. Empty,
  escaped and marker-shaped Method values and PUT are local constructor evidence
  only; Method uses field escaping (double quotes escaped, apostrophes preserved).
  Streaming/no-Content-Length remains local evidence. Local handle_options_request
  branch inspection attributes these constructors to protocol preflight; snapshots
  and classification do not prove dispatch selection, precedence or runtime allowed
  sets. CorsPreflight is protocol-only, not an empty Smithy operation error set.
  The separate S3 Control renderer, missing-Origin/method paths, actual-response
  CORS decoration and runtime enforcement remain outside this slice. Inventory now
  has 40 identities (39 streaming XML and one empty 304).
- Added PutObject InvalidRedirectLocation/400 for the existing signed PUT oracle
  with x-amz-website-redirect-location=docs/landing.html, body invalid-relative-body,
  an existing generated bucket and fixed key invalid-relative. The strict full-body/
  semantic-header AWS oracle and local endpoint test passed. An independent literal
  message and body template pin the prefix requirement, declaration, HostId, no
  Resource or echoed redirect, complete semantic headers and two supplied ID pairs
  through HTTP conversion. Local reason robustness cases prove Message text
  escaping (both quote types preserved), injection resistance and opaque marker
  handling, not additional AWS request profiles. Local parse_request_metadata /
  parse_website_redirect_location inspection attributes this to validation; neither
  constructor snapshots nor classification prove dispatch selection, precedence or
  runtime allowed sets. Streaming/no-Content-Length is local evidence. The specific
  error is absent from the pinned PutObject/service modeled sets, not proof that
  PutObject has no modeled errors. Unsupported-scheme, empty/header-byte failures,
  other operations and runtime enforcement remain unassigned. Inventory now has
  41 identities (40 streaming XML and one empty 304).

</details>

## Temporary Scanner Input

The current `scoped_runtime_source_boundaries_and_exit_baseline` test still
reads the block below via `scripts/check-scoped-error-contracts`. Delete this
entire section with that test and script in slice 1. Leave the data unchanged
until then.

<details>
<summary>Existing test input scheduled for deletion</summary>

<!-- scoped-runtime-baseline:start -->
```json
{
  "function_exits": {
    "crates/server-http/src/http/contracts/buffered.rs::get#1": {
      "render_calls": [
        "S3Response::get_object_part",
        "S3Response::get_object_range",
        "S3Response::get_object"
      ],
      "tokens_sha256": "1a6db7c4ab8ce1b0042f838173081b80f9e0669dfdb687cb9a3d902528d52d75"
    },
    "crates/server-http/src/http/contracts/buffered.rs::handle#1": {
      "render_calls": [
        "render",
        "render",
        "render"
      ],
      "tokens_sha256": "18777ccbbeaea3eb46a1981e21f2b552ce94f565f74f714cb1c4606316441122"
    },
    "crates/server-http/src/http/contracts/buffered.rs::put#1": {
      "render_calls": [
        "S3Response::put_object"
      ],
      "tokens_sha256": "5a9ed7689489931710f772f2892e2822f7e9769b6a7333d26cd7279b0130106c"
    },
    "crates/server-http/src/http/contracts/execution.rs::conflict_or_internal#1": {
      "render_calls": [],
      "tokens_sha256": "46c23e8087887b014c4f7680a72a0b34e4004a55d85f7a9db78d2767705f348d"
    },
    "crates/server-http/src/http/contracts/execution.rs::legacy_message#1": {
      "render_calls": [],
      "tokens_sha256": "62a50dd2f59b1bf950ae950cc25c7e0523784c7f0119e8cfdbfe865df7dd6645"
    },
    "crates/server-http/src/http/contracts/execution.rs::legacy_wire#1": {
      "render_calls": [],
      "tokens_sha256": "d2820b610a8cf0eb76598fc817c4b6270f6069a02567d81e7a532529dcd45074"
    },
    "crates/server-http/src/http/contracts/execution.rs::render_legacy#1": {
      "render_calls": [
        "error_with_ids"
      ],
      "tokens_sha256": "e652509103cb112ee87855f6e870a491cc944217f86058ee153462e0624e8a55"
    },
    "crates/server-http/src/http/contracts/execution.rs::render_scoped#1": {
      "render_calls": [
        "error_with_ids"
      ],
      "tokens_sha256": "194896fb917fb80651880f2330c41b9134edb8ad20e432b1ddc6cde857cb9f3c"
    },
    "crates/server-http/src/http/contracts/execution.rs::renderer_input#1": {
      "render_calls": [],
      "tokens_sha256": "42b0731bc324dc2ebb5c0ba35abd8c21d90648e71e97557cddb440271477d568"
    },
    "crates/server-http/src/http/contracts/mapped.rs::aborted#1": {
      "render_calls": [],
      "tokens_sha256": "89c1a9ceeab1002ab7d304699e3c279115e53f9557babf7580d921c0b66bbf7b"
    },
    "crates/server-http/src/http/contracts/mapped.rs::admission_failed#1": {
      "render_calls": [
        "render_with_policy"
      ],
      "tokens_sha256": "e40d6edf64279b00e39c634eb73a2c7e05e86218a348f604bbf0967c6bc09123"
    },
    "crates/server-http/src/http/contracts/mapped.rs::current#1": {
      "render_calls": [],
      "tokens_sha256": "3d5eb72bd2ad06b21510f4ac8d4d878c5d1c3aad3ca3d27b94837eee3dcf71ce"
    },
    "crates/server-http/src/http/contracts/mapped.rs::diagnostic#1": {
      "render_calls": [],
      "tokens_sha256": "2d6ff725dd63f21fb3506578f530c837bfe6b1f32c182ee834bd1790979520ee"
    },
    "crates/server-http/src/http/contracts/mapped.rs::invariant#1": {
      "render_calls": [],
      "tokens_sha256": "137f5a48981b20fd97232b93ebbb59bf47ed777f0a131d4c91f90ab2415a8398"
    },
    "crates/server-http/src/http/contracts/mapped.rs::is_xml#1": {
      "render_calls": [],
      "tokens_sha256": "aee05ac203bfec4ce20d076a273b4d28afa20214580cdbe3d600617c862b1507"
    },
    "crates/server-http/src/http/contracts/mapped.rs::observe#1": {
      "render_calls": [],
      "tokens_sha256": "6a40870a4fff505d557b2e3567ec47bcadfb298f8defe6a6fcdebfa62052a213"
    },
    "crates/server-http/src/http/contracts/mapped.rs::policy_for#1": {
      "render_calls": [],
      "tokens_sha256": "10167541cee6328e602c6b2c95820ecac2d87a6a1f6d95e384de98f72444d2e2"
    },
    "crates/server-http/src/http/contracts/mapped.rs::render#1": {
      "render_calls": [
        "render_with_policy"
      ],
      "tokens_sha256": "c5c78700c88cfd850625d8c820f3b18c338dc2b63cdfbf893401bf69253f5823"
    },
    "crates/server-http/src/http/contracts/mapped.rs::render_with_policy#1": {
      "render_calls": [
        "render_scoped",
        "S3Response::not_modified",
        "S3Response::precondition_failed_with_ids",
        "error_with_ids",
        "error_with_ids",
        "error_with_ids",
        "conversion_error_document"
      ],
      "tokens_sha256": "76b327e5c919da20d1045255a09cbd0685487549f185a057c8ebea6bc8fff909"
    },
    "crates/server-http/src/http/contracts/mapped.rs::select#1": {
      "render_calls": [],
      "tokens_sha256": "b8c3239f4edf653286ce5e8ddd5e449276785a1ffc49eaf0ce720c9ed8d73829"
    },
    "crates/server-http/src/http/contracts/mapped.rs::test_observation#1": {
      "render_calls": [],
      "tokens_sha256": "28f224bd15554e85d4a64254f0d54e70789d9d0188b2d643499d66abf2d33b48"
    },
    "crates/server-http/src/http/contracts/mapped.rs::worker_failed#1": {
      "render_calls": [
        "render_with_policy"
      ],
      "tokens_sha256": "93682aa74adea4f10b6f6b612fe66dcef046c43d79d4d6e98390a8f744444fd3"
    },
    "crates/server-http/src/http/contracts/mapped/conversion.rs::failed#1": {
      "render_calls": [
        "error_with_ids"
      ],
      "tokens_sha256": "f144f81de292ed1b072388e38624024c51dceb929f16e69267be3865a14e3eff"
    },
    "crates/server-http/src/http/contracts/mapped/conversion.rs::fmt#1": {
      "render_calls": [],
      "tokens_sha256": "2653f4808ab6b49105eefcc26a368b19f61419dcee2b7bf6cf7d84b64b6ebbfb"
    },
    "crates/server-http/src/http/contracts/mapped/conversion.rs::fmt#2": {
      "render_calls": [],
      "tokens_sha256": "f19f4656d6407aaf57f62ecdbe777d0d95109b90507de949df3c360562cea61e"
    },
    "crates/server-http/src/http/contracts/mapped/conversion.rs::label#1": {
      "render_calls": [],
      "tokens_sha256": "b1e92418319cd54ff6de356777b6e1794a7bdead4428acf863ab02e22da27808"
    },
    "crates/server-http/src/http/contracts/mapped/conversion.rs::source#1": {
      "render_calls": [],
      "tokens_sha256": "96723464d675ee0fe668f26d62601ce88fff3970db70bb60b9464aeca4c3bee9"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::capture#1": {
      "render_calls": [],
      "tokens_sha256": "a0206ec765f82aa8cd363004d43127ce87a8d1563a4ef83eb3401e6fa2ae7a42"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::missing_response#1": {
      "render_calls": [],
      "tokens_sha256": "ebe8b23151b3717f19e0578c8832a6e29a5583f433f71fdf84e8d8d61ea2813a"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::real_mapped_payload_tampering_is_a_debug_conversion_invariant#1": {
      "render_calls": [
        "s3_response_to_hyper"
      ],
      "tokens_sha256": "258e37ccf8eae17dca3afc746c9a3c671ccd4e59f026b42ff16b7341f732e3e0"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::real_mapped_shape_allows_only_bounded_nonsemantic_enrichment#1": {
      "render_calls": [],
      "tokens_sha256": "a73330adf500d045a5308ceeffbe6608324b465a20dc2372082eecaa7b66c9b9"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::semantic_headers#1": {
      "render_calls": [],
      "tokens_sha256": "a7f6cd5829e06c72906a3ea082e69a79e5525a28f8f49ea492ddc9686a6de1ab"
    },
    "crates/server-http/src/http/contracts/mapped/shape.rs::validate_response#1": {
      "render_calls": [],
      "tokens_sha256": "47bd77faa3f88293dc1a77af83a21d05f940a4970fec6580d49121958608b81c"
    },
    "crates/server-http/src/http/contracts/mod.rs::abort_response#1": {
      "render_calls": [],
      "tokens_sha256": "ac1c212723f9bce9945932ee6809cf9f11b987020d6f8f68f279a7e8bf6dea4f"
    },
    "crates/server-http/src/http/contracts/mod.rs::admission_rejected#1": {
      "render_calls": [
        "admission_failed"
      ],
      "tokens_sha256": "013bbd528ca779d2ba04ade971a6ac4f4f2b05b80c98b8ef29bef8d421c2a860"
    },
    "crates/server-http/src/http/contracts/mod.rs::authority#1": {
      "render_calls": [],
      "tokens_sha256": "337bc6448431f4181bd8fdf9772876fc62e5230c37f2f6256429341935ca3946"
    },
    "crates/server-http/src/http/contracts/mod.rs::body_collection_rejected#1": {
      "render_calls": [],
      "tokens_sha256": "7785a996c68f6e967d80280290c58eb94d4381f4a6d5233a62f773f10e293d9f"
    },
    "crates/server-http/src/http/contracts/mod.rs::body_error#1": {
      "render_calls": [
        "render"
      ],
      "tokens_sha256": "297d630453e66d77e5b6ea1859f3bec7a30744d679a461806b93dcc6c79d373a"
    },
    "crates/server-http/src/http/contracts/mod.rs::conversion_error_document#1": {
      "render_calls": [
        "error_xml"
      ],
      "tokens_sha256": "d430a367954d4e1a0edede35a464f2c72f7043b2f7da3e79cce13037f5b3dd3a"
    },
    "crates/server-http/src/http/contracts/mod.rs::conversion_failed#1": {
      "render_calls": [
        "conversion_failed"
      ],
      "tokens_sha256": "aeb3c2773a8c2b989d63f2c389ef4aaf5eda2718276a98c442484868fa0b307a"
    },
    "crates/server-http/src/http/contracts/mod.rs::empty_complete#1": {
      "render_calls": [],
      "tokens_sha256": "5d91d6b80cabcf10cf2bdf2ecbd7ab7c36f092f24aba2ff2686aefef8642e43e"
    },
    "crates/server-http/src/http/contracts/mod.rs::error#1": {
      "render_calls": [],
      "tokens_sha256": "81b515b9da414a052c14e031b4f72bbecc3d5757f0c62b23040e7be3215294bb"
    },
    "crates/server-http/src/http/contracts/mod.rs::execute#1": {
      "render_calls": [],
      "tokens_sha256": "72bc1a4e92f43a3ebb9130426678ae59070b0ee7c47f86bd8525dd269f8aad0d"
    },
    "crates/server-http/src/http/contracts/mod.rs::failure#1": {
      "render_calls": [],
      "tokens_sha256": "238bfc8c1b2175d3b9155e6fbe2cda3e353eaea6e09e6ee07d6b8a4b01fa4cc7"
    },
    "crates/server-http/src/http/contracts/mod.rs::fmt#1": {
      "render_calls": [],
      "tokens_sha256": "f19f4656d6407aaf57f62ecdbe777d0d95109b90507de949df3c360562cea61e"
    },
    "crates/server-http/src/http/contracts/mod.rs::from#1": {
      "render_calls": [],
      "tokens_sha256": "fe952548042d21af25a8ddc8b341c695e0498256f8b1add13122b3a1be60da2e"
    },
    "crates/server-http/src/http/contracts/mod.rs::handle_buffered#1": {
      "render_calls": [],
      "tokens_sha256": "f94fa964b2c407036d3dc86fa210ab67c67e66e9175e0f17f19e4934f4808974"
    },
    "crates/server-http/src/http/contracts/mod.rs::has_outgoing_body#1": {
      "render_calls": [],
      "tokens_sha256": "c6af76928ace57cf4e5ff15ae444264401150cae057c0f0f154d46a77f713f76"
    },
    "crates/server-http/src/http/contracts/mod.rs::into_error#1": {
      "render_calls": [],
      "tokens_sha256": "e14ab2c9b606f9eb611d96c297fe357e497c1217a1d378cd4b53151c1a63d6bd"
    },
    "crates/server-http/src/http/contracts/mod.rs::into_outcome#1": {
      "render_calls": [],
      "tokens_sha256": "edbb9ce29e33d18ca2da64e8e627a60a44080a61a485fe9eb10444db6021ef21"
    },
    "crates/server-http/src/http/contracts/mod.rs::label#1": {
      "render_calls": [],
      "tokens_sha256": "3400a46031ea4fb7a20339abfe6af5d496fb268c10d2cbe4c98ab698eded4ced"
    },
    "crates/server-http/src/http/contracts/mod.rs::legacy_execution_error#1": {
      "render_calls": [
        "render_legacy"
      ],
      "tokens_sha256": "9d251f33c0907b0f774b1233942b9fe1e59bfd1657ccbc5744cacb56c1c27751"
    },
    "crates/server-http/src/http/contracts/mod.rs::legacy_execution_message#1": {
      "render_calls": [],
      "tokens_sha256": "931ef51e9d343b230f08f9a9aa94b3cdc324a6eedb20e845738a35130e3bacc4"
    },
    "crates/server-http/src/http/contracts/mod.rs::matches_evaluation#1": {
      "render_calls": [],
      "tokens_sha256": "b069758130a399d4ae18f3c12d1a30f337bd74910e22e98136b928819d4a6737"
    },
    "crates/server-http/src/http/contracts/mod.rs::observe_transport#1": {
      "render_calls": [],
      "tokens_sha256": "6fe38f1110d64d84ac4ca0fc1dc0e09f9a1ee0afd347e8904bb9ec8dd08925a3"
    },
    "crates/server-http/src/http/contracts/mod.rs::parsing_rejected#1": {
      "render_calls": [],
      "tokens_sha256": "950c202c9e259e667d3f64406ae9dc3136563d610a90df3fb6654e2c8508363d"
    },
    "crates/server-http/src/http/contracts/mod.rs::permits#1": {
      "render_calls": [],
      "tokens_sha256": "28d479db85787c8706328daec77e897937c9351c5f1696a7cf71c8f5e808707f"
    },
    "crates/server-http/src/http/contracts/mod.rs::prepare_streaming#1": {
      "render_calls": [],
      "tokens_sha256": "6fa86a039e5f471f8701e70147feea2b1fd0432f06bed23be0254f229b903b3c"
    },
    "crates/server-http/src/http/contracts/mod.rs::prime#1": {
      "render_calls": [
        "render"
      ],
      "tokens_sha256": "91f1d10e6027d0d6533629da2a6bbbbc89223aa099cbcce89d9558495d08fa81"
    },
    "crates/server-http/src/http/contracts/mod.rs::protocol#1": {
      "render_calls": [],
      "tokens_sha256": "5b55766d5b2ca54c445827160f4d1ba3aa9c5fa09b58ec55653866bbf2f4a43b"
    },
    "crates/server-http/src/http/contracts/mod.rs::protocol_context#1": {
      "render_calls": [],
      "tokens_sha256": "5641a98d13e9f75d62bcd5190d4c358a45cf7a729f938c269be297ef0ccde00e"
    },
    "crates/server-http/src/http/contracts/mod.rs::protocol_rejected#1": {
      "render_calls": [
        "render"
      ],
      "tokens_sha256": "0e1f398ea19db708d47b02829d8ebab19690bb31115bee7aadf6619cbeb2621a"
    },
    "crates/server-http/src/http/contracts/mod.rs::render#1": {
      "render_calls": [
        "render"
      ],
      "tokens_sha256": "57d90b895d26d46c06c36f1aff3d42c480a0f6ffaf019a97e0dfefc2485aea2c"
    },
    "crates/server-http/src/http/contracts/mod.rs::routing_rejected#1": {
      "render_calls": [],
      "tokens_sha256": "c6c263d7185a1b89daf57e83912ab5d652dcc7267b61db2ed44c8e610b90d25c"
    },
    "crates/server-http/src/http/contracts/mod.rs::selected#1": {
      "render_calls": [],
      "tokens_sha256": "702b875f0a4efa0713921161cfa48c95ebb20eadcb2e213a8e14146829f0f2d8"
    },
    "crates/server-http/src/http/contracts/mod.rs::selected#2": {
      "render_calls": [],
      "tokens_sha256": "c9b3838269f97c65751fc521e3158cb52aca91d5e5adbe60adb298c4aafb9616"
    },
    "crates/server-http/src/http/contracts/mod.rs::source#1": {
      "render_calls": [],
      "tokens_sha256": "be403891adcfeef3db4264bd20e3c4caa79a6ec0a61db06dc3f8ea774bc2f5cc"
    },
    "crates/server-http/src/http/contracts/mod.rs::take_first_read#1": {
      "render_calls": [],
      "tokens_sha256": "2afc3d8d0aa3ba8ba1192d6696168eb81f761aceaf4c2b6525a98612dfce9d8d"
    },
    "crates/server-http/src/http/contracts/mod.rs::validation_error#1": {
      "render_calls": [
        "render"
      ],
      "tokens_sha256": "9d811cd29f7944fe781e96688dea7cb12ed035c7cbcc005f2868c4809a343b56"
    },
    "crates/server-http/src/http/contracts/mod.rs::worker_failed#1": {
      "render_calls": [
        "worker_failed"
      ],
      "tokens_sha256": "29bffe25be99011123a6c52bea367be85abb0d2c2b31bee8667306efbd9f9ef1"
    },
    "crates/server-http/src/http/contracts/mod.rs::worker_failed#2": {
      "render_calls": [
        "worker_failed"
      ],
      "tokens_sha256": "569e144c5d2b243abf7ef7151f5b6cb032db9114af11f3a165116cfe5b9547d0"
    },
    "crates/server-http/src/http/contracts/streaming.rs::prepare#1": {
      "render_calls": [],
      "tokens_sha256": "b2041a023952b7fb5abd17ca4384132b9642db329c145ed1796e932bd5092062"
    },
    "crates/server-http/src/http/contracts/transport.rs::accepted#1": {
      "render_calls": [],
      "tokens_sha256": "8e5f3efa9a0171461ab2c958ee4a872658f04cff375ec2bb8d1bf6be37680c16"
    },
    "crates/server-http/src/http/contracts/transport.rs::accepted#2": {
      "render_calls": [],
      "tokens_sha256": "f65182cdf53fa521a87987dd8d468bf113c80e9d5b216753cf234d9310a41470"
    },
    "crates/server-http/src/http/contracts/transport.rs::attach#1": {
      "render_calls": [],
      "tokens_sha256": "575dcd14f1ce22fe92e27331bf9070a7f28a7825e8727f5ef06168e91e90b8dd"
    },
    "crates/server-http/src/http/contracts/transport.rs::attach_owner#1": {
      "render_calls": [],
      "tokens_sha256": "4873fbb2f0c0ab4fb0037c525e22809cc97fece75f4450753500f2ec41a87957"
    },
    "crates/server-http/src/http/contracts/transport.rs::attach_response#1": {
      "render_calls": [],
      "tokens_sha256": "1e786d897d9eda3122e583d56ac0ea07dc512f673b043621f0cf8bcb7ec1363e"
    },
    "crates/server-http/src/http/contracts/transport.rs::begin_request#1": {
      "render_calls": [],
      "tokens_sha256": "c6ff89f5eeb10717e93d95c48c69f33a8eb54ccdf11042fc6ccb1e5f70d529c0"
    },
    "crates/server-http/src/http/contracts/transport.rs::bytes#1": {
      "render_calls": [],
      "tokens_sha256": "85d4d50971cbae2470eff46d33bc9fb59bc7d777bef1097a40b97f1fdbfc91f7"
    },
    "crates/server-http/src/http/contracts/transport.rs::cancel#1": {
      "render_calls": [],
      "tokens_sha256": "7af1d0ca3057ad20a78f2853793abecb5baa8aba8443d771e3930f6462788080"
    },
    "crates/server-http/src/http/contracts/transport.rs::cancel#2": {
      "render_calls": [],
      "tokens_sha256": "75310349bbc5a319389440ac2fc000b9e11ec1918942927251173a50135c1e8b"
    },
    "crates/server-http/src/http/contracts/transport.rs::cancel#3": {
      "render_calls": [],
      "tokens_sha256": "c15f07bd60caad1d5584513b34e453c29249dcfc96c68ec5d22c5d941e3c2f63"
    },
    "crates/server-http/src/http/contracts/transport.rs::cancel#4": {
      "render_calls": [],
      "tokens_sha256": "1bfb851712e55b910e6bc2064b244e9e9ad151bd98b03c8f0ffa12fd43422564"
    },
    "crates/server-http/src/http/contracts/transport.rs::closed#1": {
      "render_calls": [],
      "tokens_sha256": "55791c9265a829b87d83454c10c6ed28ee1818e9176b632c292a86e49db080fc"
    },
    "crates/server-http/src/http/contracts/transport.rs::closed#2": {
      "render_calls": [],
      "tokens_sha256": "838753732402f4ce0f31acfa43db98dd13db49c9874deeb9dc8c9a3eb7285726"
    },
    "crates/server-http/src/http/contracts/transport.rs::commit#1": {
      "render_calls": [],
      "tokens_sha256": "b819b26ce237a43b3f61245b4d04b85d6d3d3e32c86de942668a4eadb59b01eb"
    },
    "crates/server-http/src/http/contracts/transport.rs::commit#2": {
      "render_calls": [],
      "tokens_sha256": "db3caf825a0f05b817fa6e9cb81777b36e8020f829b9fe36d123e77a67a9234e"
    },
    "crates/server-http/src/http/contracts/transport.rs::committed#1": {
      "render_calls": [],
      "tokens_sha256": "0392fa7007c270cda095d185541fd930c209a7e325bb6f783b76830bcc74cabb"
    },
    "crates/server-http/src/http/contracts/transport.rs::complete_active#1": {
      "render_calls": [],
      "tokens_sha256": "66043e4714e9e6ab206aee3463c855800ef876fbefba79182db6ef71f0bec7e0"
    },
    "crates/server-http/src/http/contracts/transport.rs::default#1": {
      "render_calls": [],
      "tokens_sha256": "2e22bc9c7f20c930b181ee7bc82404687e13df9ce91f37aa6d0d06120c936d2a"
    },
    "crates/server-http/src/http/contracts/transport.rs::default#2": {
      "render_calls": [],
      "tokens_sha256": "22dc583cf5cc0bfada565b5340a708452c393c5ecc51eb1518b037c7a7d68eab"
    },
    "crates/server-http/src/http/contracts/transport.rs::drop#1": {
      "render_calls": [],
      "tokens_sha256": "2bc87c1cda60d04ff0bd4f60694c9804ac492d868fb6e0800dbdd4281692a114"
    },
    "crates/server-http/src/http/contracts/transport.rs::empty#1": {
      "render_calls": [],
      "tokens_sha256": "d5edddbdbc2369a820e697c8c2802335b8bdfd831cd261430de6be645cdc622e"
    },
    "crates/server-http/src/http/contracts/transport.rs::finish#1": {
      "render_calls": [],
      "tokens_sha256": "db14826b46bf0da3a6be62b2e7b1f92b194c207256a6eceb0d19022aacb8a6f4"
    },
    "crates/server-http/src/http/contracts/transport.rs::flushed#1": {
      "render_calls": [],
      "tokens_sha256": "80d060cca41fcfd2fda11e7c30a6fee7a4587499b70f6fb11e0b3229879c623c"
    },
    "crates/server-http/src/http/contracts/transport.rs::is_write_vectored#1": {
      "render_calls": [],
      "tokens_sha256": "5b14ec7c59b92594af13583d08fb3d9368006647169b055aa6c420d4b69be48c"
    },
    "crates/server-http/src/http/contracts/transport.rs::line#1": {
      "render_calls": [],
      "tokens_sha256": "680f647f26aa0db4d0f0d2d50ef5eede37edd9356f4320292bf9e7507478b5d4"
    },
    "crates/server-http/src/http/contracts/transport.rs::new#1": {
      "render_calls": [],
      "tokens_sha256": "38b72bd1ab8e6c27d50c49d13aa58b6beb0c8949865f61b8eef03f6a86e985e9"
    },
    "crates/server-http/src/http/contracts/transport.rs::new#2": {
      "render_calls": [],
      "tokens_sha256": "56905460ce7cafe13a2320ca3a93d27808c78d6e91110b8244a0453e28aa2899"
    },
    "crates/server-http/src/http/contracts/transport.rs::payload_flushed#1": {
      "render_calls": [],
      "tokens_sha256": "edb380ba11279e149a3045ef7c10f97028ac87a6d391fa298f6df149910ed2fc"
    },
    "crates/server-http/src/http/contracts/transport.rs::poll_flush#1": {
      "render_calls": [],
      "tokens_sha256": "886e7e9be9c1b14a71bd06073ed2c098d260bbdbcc4b563b163353b530045950"
    },
    "crates/server-http/src/http/contracts/transport.rs::poll_read#1": {
      "render_calls": [],
      "tokens_sha256": "90b57f3724aeabd5be84ce0ae74d0359d026d183914f4c386a9e46b3df3f1cec"
    },
    "crates/server-http/src/http/contracts/transport.rs::poll_shutdown#1": {
      "render_calls": [],
      "tokens_sha256": "3e0b0def6f33dd2fbf08ad307633263daa212306a7182839b1fcb9fcdad36344"
    },
    "crates/server-http/src/http/contracts/transport.rs::poll_write#1": {
      "render_calls": [],
      "tokens_sha256": "c897a835f7d032c1a62fb382f0df59ea7c061e83df0ddefc92e2287f4451aa7c"
    },
    "crates/server-http/src/http/contracts/transport.rs::poll_write_vectored#1": {
      "render_calls": [],
      "tokens_sha256": "46ddda72e48a7903afffb70a60e4c80c0f890dd016594b276d9cd37455d8751f"
    },
    "crates/server-http/src/http/contracts/transport.rs::push#1": {
      "render_calls": [],
      "tokens_sha256": "f44de516d1b781c57655de2c4fcfbad7363c7393bebb3cfdd9801833c089af93"
    },
    "crates/server-http/src/http/contracts/transport.rs::reset#1": {
      "render_calls": [],
      "tokens_sha256": "a2648ebed35ccf6e031efe413bf67aa8b0ecbb7224de6e629a7bd193442f997e"
    },
    "crates/server-http/src/http/contracts/transport.rs::resume#1": {
      "render_calls": [],
      "tokens_sha256": "a9f73676197fc710f42499b8f3253b06a0164d51d52275854112f43bde065274"
    },
    "crates/server-http/src/http/contracts/transport.rs::terminate#1": {
      "render_calls": [],
      "tokens_sha256": "12436775d7bf67776af24bde9d857843dfc8fd141ad9751cd9a8ea81573e2dd1"
    },
    "crates/server-http/src/http/contracts/transport.rs::truncated#1": {
      "render_calls": [],
      "tokens_sha256": "0286adf57ef4ebc6a97de557e2234ca1f780fcc869b5bbc994f059afcb498e06"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::cancellation_before_or_after_attachment_disconnects_the_worker#1": {
      "render_calls": [],
      "tokens_sha256": "f6b3b2510c46aff5f2ab9f18a32f6083688172a03a9b58df17e112a29e60b345"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::commitment_and_payload_flush_are_observed_above_real_tls#1": {
      "render_calls": [],
      "tokens_sha256": "18dd46281aa5de108791921eea91210b0f0adb62557a29bea893efb38a80d67a"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::informational_response_survives_every_split_across_registration#1": {
      "render_calls": [],
      "tokens_sha256": "2fef7c436b77089feb6ff6e3ac6ad5f25683635af1e677abe4cfc6467cd609c1"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::is_write_vectored#1": {
      "render_calls": [],
      "tokens_sha256": "4a3fc9ddff7534cefa2fd36b89864d308a00af8a873cb4a181950b337ab3f576"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::pipelined_response_owners_skip_chunk_data_trailers_head_and_304#1": {
      "render_calls": [],
      "tokens_sha256": "5e1a009e98b4e3fe7f9b4bba05264f85bd2d00f268158e760254d5447bdc642b"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::poll_flush#1": {
      "render_calls": [],
      "tokens_sha256": "196c3a595dadf788a18f9bed61bd9a3adc8e08e9136fccaa3d4d4d0f0bce3c85"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::poll_read#1": {
      "render_calls": [],
      "tokens_sha256": "161788299b38651c868e31be2db5b347f0508fd65cbb8d43afab00fb642d94bc"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::poll_shutdown#1": {
      "render_calls": [],
      "tokens_sha256": "161788299b38651c868e31be2db5b347f0508fd65cbb8d43afab00fb642d94bc"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::poll_write#1": {
      "render_calls": [],
      "tokens_sha256": "44df2c1d47ecb40ad7d1e804ac54f8e59da7c437ec6151630ac4387b9bbea1d5"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::poll_write_vectored#1": {
      "render_calls": [],
      "tokens_sha256": "f9a38147546c58eb30c8f62a5a950af17fcdacb09d24857c28f098625522ae95"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::signal#1": {
      "render_calls": [],
      "tokens_sha256": "6ad441e2be70273df94072d812661ac64b2d6104f39b4a86b2cf54c3e019f2f0"
    },
    "crates/server-http/src/http/contracts/transport/tests.rs::vectored_partial_writes_and_flush_backpressure_do_not_resume_early#1": {
      "render_calls": [],
      "tokens_sha256": "9637880f6b79b95ad3844804b12f23dc126bce2c4d579c8783819f5838f6cf2f"
    },
    "crates/server-http/src/http/mod.rs::abort_streaming_put#1": {
      "render_calls": [],
      "tokens_sha256": "328122b436c5b0e7eeed0cf6382b12b4d0e5114e7673ff9e57fcf483293742c9"
    },
    "crates/server-http/src/http/mod.rs::drop#1": {
      "render_calls": [],
      "tokens_sha256": "d6f4d4a640399d4a759e5f886455a10ba28c6210f01f5cd8d3ab16f7c86743c5"
    },
    "crates/server-http/src/http/mod.rs::finalize_streaming_put#1": {
      "render_calls": [
        "S3Response::put_object"
      ],
      "tokens_sha256": "37e745b71c37dd6e61296b25cc6fde57f41ac7f1b6c20dd9fea9ee6abe3e922a"
    },
    "crates/server-http/src/http/mod.rs::handle_s3_request#1": {
      "render_calls": [],
      "tokens_sha256": "776b5d635b967a36ed066c4f5d9ec7e4d5e3379e7a243ed1f148f5312b8a91ef"
    },
    "crates/server-http/src/http/mod.rs::handle_service_request#1": {
      "render_calls": [
        "routing_rejected",
        "S3Response::s3_control_invalid_uri",
        "S3Response::outer_empty_bad_request",
        "S3Response::s3_control_frontend_bad_request",
        "error_with_ids",
        "S3Response::s3_control_head_method_not_allowed",
        "S3Response::s3_control_method_not_allowed",
        "S3Response::s3_control_error_with_ids",
        "S3Response::not_modified",
        "S3Response::precondition_failed_with_ids",
        "error_with_ids",
        "S3Response::s3_control_error_with_ids",
        "error_with_ids"
      ],
      "tokens_sha256": "bc44df43b066449d4ce0b1ee94a9b7df31595bbbe0962eb2b3ad36de2b61589b"
    },
    "crates/server-http/src/http/mod.rs::poll_frame#1": {
      "render_calls": [
        "abort_response"
      ],
      "tokens_sha256": "2a050d39695df0808459c912f14cfd1ffe0d1234aead77fdb888df60cb02fc4e"
    },
    "crates/server-http/src/http/mod.rs::put_single_segment_object#1": {
      "render_calls": [
        "S3Response::put_object"
      ],
      "tokens_sha256": "ef1ee669013f5f9540632e96a6e71d5e4577e42496cf63b66dde3b1e0e0f6705"
    },
    "crates/server-http/src/http/mod.rs::s3_response_to_hyper#1": {
      "render_calls": [
        "internal_error_response",
        "conversion_failed",
        "internal_error_response",
        "internal_error_response",
        "internal_error_response",
        "internal_error_response",
        "internal_error_response"
      ],
      "tokens_sha256": "8c399c66535c89322b1e8e2cfde0faae2819ba2c12a971bf6a114bb419734509"
    },
    "crates/server-http/src/http/mod.rs::start_streaming_put_session#1": {
      "render_calls": [],
      "tokens_sha256": "ed2972e41ceb852d6a6088c1c7ef8e2106523db6ee5f0f17400466e434cbe615"
    },
    "crates/server-http/src/http/mod.rs::streaming#1": {
      "render_calls": [],
      "tokens_sha256": "20732cdd9e368728b61ca2dd823834a67edf2033051bd002993392a8fb3856a1"
    },
    "crates/server-http/src/http/mod.rs::streaming_append_segment#1": {
      "render_calls": [],
      "tokens_sha256": "6f38e8465731508ae897af88fa43d37fb1c33da9d50f5bc03d3ad7a37e8ad638"
    },
    "crates/server-http/src/http/request.rs::percent_decode_strict#1": {
      "render_calls": [],
      "tokens_sha256": "662b293b2cf32e0c643c0ab885445d4b738551df000f6848a30519791769fb9e"
    },
    "crates/server-http/src/http/router.rs::parse_bucket_name#1": {
      "render_calls": [],
      "tokens_sha256": "90c4988833f65e8faef9cca001118c639d2b7f21c5e66382f892230b88c4fe54"
    },
    "crates/server-http/src/http/router.rs::route#1": {
      "render_calls": [],
      "tokens_sha256": "d4a8d35546c25368a6ea3dfbe63560fa687426b711edd688f1e58bae728eaff1"
    },
    "crates/server-http/src/http/router.rs::route_service#1": {
      "render_calls": [],
      "tokens_sha256": "54fd202ee89405225febe8f33235090c8e0ec0c13434133ddc8b37ac86f82bb4"
    },
    "crates/server-http/src/http/router.rs::validate_object_key#1": {
      "render_calls": [],
      "tokens_sha256": "edbda06bf168ceb8dd5a358694b11aa6d6f09791bf3f49d9a2bc40c7a0b2fde5"
    },
    "crates/server-http/src/http/serve.rs::abort_streaming#1": {
      "render_calls": [],
      "tokens_sha256": "2ff78be48d0978cc45ace6c0735a6d220be2db8272e6a94ca251b36878e4f0bd"
    },
    "crates/server-http/src/http/serve.rs::append_streaming_put_buffer#1": {
      "render_calls": [
        "render",
        "worker_failed"
      ],
      "tokens_sha256": "8fb4536814e47976e4a9c0b88c5edb0802570d0b34710b5c5e55d11d98c3cf4c"
    },
    "crates/server-http/src/http/serve.rs::ensure_streaming_put_session#1": {
      "render_calls": [
        "render",
        "worker_failed"
      ],
      "tokens_sha256": "740a6b47fa493f3e409969c405aaaab9dd5eada4435c09746f075b25874712ed"
    },
    "crates/server-http/src/http/serve.rs::finish_streaming_prepare_failure#1": {
      "render_calls": [],
      "tokens_sha256": "af04bd21ace0e0b7aec6271be6b7eaad423b88003d4216ada69aa13c52b5cb51"
    },
    "crates/server-http/src/http/serve.rs::handle#1": {
      "render_calls": [
        "admission_rejected",
        "routing_rejected",
        "error_with_ids",
        "parsing_rejected",
        "error_with_ids",
        "validation_error",
        "error_with_ids",
        "error_with_ids",
        "error_with_ids",
        "internal_error_response",
        "body_collection_rejected",
        "error_with_ids",
        "parsing_rejected",
        "error_with_ids",
        "worker_failed"
      ],
      "tokens_sha256": "9aed613c4478b7060d20d2ab22b6d7cb5e174091ee3d970ab08fd31a1b4af0a2"
    },
    "crates/server-http/src/http/serve.rs::handle_streaming_put#1": {
      "render_calls": [
        "render",
        "worker_failed",
        "body_error",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "error_response",
        "render",
        "worker_failed",
        "render",
        "worker_failed"
      ],
      "tokens_sha256": "dbc5cbc14e152acd993fac6658c81c844bc77a82e69f90645bf4599ecadf917f"
    },
    "crates/server-http/src/http/serve.rs::ingest_streaming_put_payload#1": {
      "render_calls": [
        "body_error",
        "error_response"
      ],
      "tokens_sha256": "5571e9b3f234ab5a2866b6cc71acf79b4ed13df11b4a3630302a121f5b480b31"
    },
    "crates/server-http/src/http/serve.rs::is_scoped_buffered_get#1": {
      "render_calls": [],
      "tokens_sha256": "9d31ab177edda8d780d7f87169e7eaad88038f0646b6c2a469b5e2a4580666d5"
    },
    "crates/server-http/src/http/serve.rs::is_streaming_write_for_endpoint#1": {
      "render_calls": [],
      "tokens_sha256": "ba9d10fd2405ddc1a287ab4bdf4587186325a4d32d15ab7842597b425bae84fd"
    },
    "crates/server-http/src/http/serve.rs::response_to_hyper_with_request_body#1": {
      "render_calls": [
        "s3_response_to_hyper"
      ],
      "tokens_sha256": "ada16b15de2b581932017c37a897e72cfa7cb834489602ba176bfa0d347a67b0"
    },
    "crates/storage/src/cluster/core.rs::exhausted#1": {
      "render_calls": [],
      "tokens_sha256": "40faf30cef4a615d44a1be6b408ea93c0058de7117d66612a948aac3fd1b5be5"
    },
    "crates/storage/src/cluster/metadata_operations.rs::install_snapshot_sensitive_metadata_command_or_drain_with_work_budget_classified#1": {
      "render_calls": [],
      "tokens_sha256": "d4ef9f558a6126b6988bd021a7daa1127118a2eba5e8bb7482c8e66cc36cb607"
    },
    "crates/storage/src/cluster/metadata_operations.rs::install_snapshot_sensitive_metadata_command_or_drain_with_work_budget_classified_inner#1": {
      "render_calls": [],
      "tokens_sha256": "faa3e5faa77e120c946b1d4f9e39723c8eb7e50cf6dc240530e846ba402e41fd"
    },
    "crates/storage/src/cluster/payload_operations.rs::commit_direct_put_object_from_payload_shards_with_route_validation#1": {
      "render_calls": [],
      "tokens_sha256": "537bcd9c17b009bc31c6bf6ade9440e3e16504253c0c4178dcf21baa2065701b"
    },
    "crates/storage/src/cluster/payload_operations.rs::drain_pending_object_metadata_command_outcome_for_semantic_projection_with_work_budget#1": {
      "render_calls": [],
      "tokens_sha256": "40a1d9efe937d3f1afd3b84af3f2d7fc61c011d85cd130aca2832bd95aa49757"
    },
    "crates/storage/src/cluster/payload_operations.rs::finish_exact_pending_object_metadata_command_with_work_budget#1": {
      "render_calls": [],
      "tokens_sha256": "248f7fc57673b9a97369391ace608d67ce76d2e25e871b3eb80e2bd9a11f8a27"
    },
    "crates/storage/src/cluster/payload_operations.rs::wait_for_same_object_direct_put_recovery_with_work_budget#1": {
      "render_calls": [],
      "tokens_sha256": "05b3daa66b8f62e0a6141013c00d32a15ad4fa04e02e193f19f6dc8d85190eba"
    },
    "crates/storage/src/cluster/payload_operations.rs::wait_for_transferred_metadata_command_with_work_budget#1": {
      "render_calls": [],
      "tokens_sha256": "0df11629948855a9ff91429fe4d8600c2de105683efd384f6bbace0306e9cd5b"
    },
    "crates/storage/src/cluster/request_ops/metadata_commands.rs::classify_metadata_command_budget_exhaustion_with_route_mode#1": {
      "render_calls": [],
      "tokens_sha256": "71e853ec56fd26086a5468365a9ce2e97e9be951716986bb171f3cfcb5f1f696"
    },
    "crates/storage/src/cluster/request_ops/metadata_commands.rs::metadata_command_budget_exhaustion_outcome#1": {
      "render_calls": [],
      "tokens_sha256": "222cd24137fb42b82fefdf5e938de0baf1d357243b82977635a42b96e3ed7fce"
    },
    "crates/storage/src/cluster/request_ops/metadata_commands.rs::resolve_metadata_command_abandonment_observation#1": {
      "render_calls": [],
      "tokens_sha256": "ea3c18d2c880f9791dbe70a061768cce6c60dea4d9862bc8b29c1a70d332a6d3"
    }
  },
  "module_tokens": {
    "crates/auth/src/error.rs": "412fdae569e40905300b929861d72abf29a3bd046aa1d18154249d04062e9dd8",
    "crates/server-core/src/error.rs": "3d58773a838c1d8f760dbabdca0b2d338908127b14b25f59d8d62cef01141d0e",
    "crates/server-http/src/http/contracts/buffered.rs": "ef43e3c949562c754e717c092350a61fc2d247d08fab1b2d5ec47bff84b89e20",
    "crates/server-http/src/http/contracts/execution.rs": "bb99910f20ada6c33c0c212a1e0020549939f49f45aa65cd9c2eca0a8a330213",
    "crates/server-http/src/http/contracts/mapped.rs": "436d61e1c5f0802b1c716ea57ac197ab9db277de5b76843f34e944327feee22b",
    "crates/server-http/src/http/contracts/mapped/conversion.rs": "153b668c59da731e410c1e56350c9908de451590add2697367cb17144be35527",
    "crates/server-http/src/http/contracts/mapped/shape.rs": "77281303327b12ae4074ef308ca9dc74b379251dfb24e8f54a7e3e8f9bf0c757",
    "crates/server-http/src/http/contracts/mod.rs": "5877836d4a1b334f68a5d52db8ee18421936f7155673701baec26cb665b3c3a1",
    "crates/server-http/src/http/contracts/streaming.rs": "c10418815d8f303ccc656d62bab39b278d9c7c60574c7dd64721b864857e2063",
    "crates/server-http/src/http/contracts/transport.rs": "f1a91a13c16205b31c7fdf28ddcdcf453b81bc7067c215fceafd646d604fa37c",
    "crates/server-http/src/http/contracts/transport/tests.rs": "0ddfcd37bad95626cd19669bf3606694fe232ec67399813c3c37d8736ba161ac",
    "crates/server-http/src/http/response.rs": "ca1186ecb25eddbc9a2d4bd365bc0d3a8a523af950486c330a744eea2010cc76",
    "crates/server-http/src/http/xml.rs": "e93d7b92b454b709b10e286a3bad5655a307935781f85b16ebd18cd69ddc016e"
  },
  "protocol_routing_sources": [
    "InvalidBucketName",
    "InvalidRequest",
    "InvalidURI",
    "KeyTooLongError",
    "MethodNotAllowed",
    "PutMultipartUploadMethodNotAllowed"
  ],
  "schema": 1,
  "source_selectors": {
    "AuthError": {
      "AccessDenied": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "DuplicateAuthorizationHeader": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "ExpiredSessionToken": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "ExpiredToken": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "IdentityProviderFailure": "not admitted here: consumed earlier or deferred outside this slice",
      "InvalidCredentialScope": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidCredentialScopeRegion": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidCredentialScopeService": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidHeaderCredentialRegion": "not admitted here: consumed earlier or deferred outside this slice",
      "InvalidHeaderCredentialService": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidQueryCredentialRegion": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidQueryCredentialService": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "InvalidQueryParam": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MalformedAuth": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MalformedAuthComponents": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MalformedSignedHeaders": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MissingAuth": "not admitted here: consumed earlier or deferred outside this slice",
      "MissingQueryParam": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MissingSignedHeader": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "MultipleAuthMechanisms": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "PresignedRequestExpired": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "RequestExpired": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "RequestNotYetValid": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "SessionTokenKeyRingUnavailable": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "SignatureMismatch": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "UnexpectedSecurityToken": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "UnknownAccessKey": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "UnsignedHeaders": "authentication selector referenced: checked owner/stage decide allowance; not coverage",
      "UnsupportedAuthType": "authentication selector referenced: checked owner/stage decide allowance; not coverage"
    },
    "ServerError": {
      "AccessControlListNotSupported": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "AccessDenied": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "AccountRegionalNamespaceHeaderRequiresSuffix": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "AnonymousApiAccessDenied": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "Auth": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "BadDigest": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "BadRequest": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BlockPublicPolicyAccessDenied": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BucketAlreadyExists": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BucketAlreadyOwnedByYou": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BucketListing": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BucketNotEmpty": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "BucketNotFound": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "BucketSnapshotLoad": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "BucketWriteDrain": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "ChecksumDigestMismatch": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "CompleteMultipartChecksumHeaderInvalid": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "CompleteMultipartEmptyIfMatch": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "CompleteMultipartExpectedSizeHeaderInvalid": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "CompleteMultipartIfNoneMatchNotImplemented": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "CompleteMultipartMissingPartChecksum": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "CompleteMultipartTooManyParts": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "ConditionalRequestConflict": "rejected raw source: checked execution/evaluation or a later operation contract required",
      "ContentMd5Mismatch": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "DeleteMarkerHit": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "DeleteObjectEmptyIfMatch": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "DeleteObjectsKeyTooLong": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "DirectPut": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "DuplicateChecksumHeader": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "Ec": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "EntityTooSmall": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "EvaluatedCondition": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "Execution": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "GlobalNamespaceHeaderRejectedForAccountRegionalBucket": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "HeadDeleteMarkerMethodNotAllowed": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "HeaderNotImplemented": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "IdentityProvider": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "IllegalVersioningConfiguration": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "IncompleteBody": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "IntegrityError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InternalError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidArgument": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidArgumentValue": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidBucketAclWithBlockPublicAccessError": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidBucketAclWithObjectOwnership": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidBucketName": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidBucketNamespace": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidBucketState": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidChunkSize": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidDigest": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidEncryptionAlgorithmError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidManagedEncryptionReadHeader": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidPart": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidPartNumber": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidPartOrder": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidPolicyDocument": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidRange": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidRedirectLocation": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidRequest": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidRequestHostId": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidSseCustomerKeyMd5": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidTag": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidTaggingHeader": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidURI": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "InvalidUploadPartCopyNumber": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidUploadPartNumber": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "InvalidVersionId": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "KeyTooLongError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "LifecycleMaintenance": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "LifecycleMutation": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MalformedChunkedBody": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MalformedPOSTRequest": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MalformedPolicy": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MalformedTrailerError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MalformedXML": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MalformedXMLNoDecl": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MaxMessageLengthExceeded": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MetadataBlobError": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MetadataTooLarge": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MetadataTooLargeDetailed": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MethodNotAllowed": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MissingContentLength": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MissingNamespaceHeader": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MissingRequestBodyError": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MissingSseCustomerAlgorithm": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MissingSseCustomerKey": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MissingSseCustomerKeyMd5": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "MultipartCompletion": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "MultipartManagement": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchBucketPolicy": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchCorsConfiguration": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchLifecycleConfiguration": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchPublicAccessBlockConfiguration": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchTagSet": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NoSuchUpload": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "NotImplemented": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "NotModified": "rejected raw source: checked execution/evaluation or a later operation contract required",
      "ObjectLockConfigurationNotFound": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "ObjectLockProtectedAccessDenied": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "ObjectMetadataListing": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "ObjectMetadataMutation": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "ObjectNotFound": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "ObjectRead": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "ObjectTooLarge": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "OperationAborted": "rejected raw source: checked execution/evaluation or a later operation contract required",
      "OwnershipControlsNotFound": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "PostObjectHeaderAuthUnsupported": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "PostObjectNoAccessKeyPresented": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "PostPolicyAccessDenied": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "PostPolicyConditionAccessDenied": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "PreconditionFailed": "rejected raw source: checked execution/evaluation or a later operation contract required",
      "PresignedStreamingContentSHA256Mismatch": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "PresignedStreamingIncompleteBody": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "PutMultipartUploadMethodNotAllowed": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "QueryParameterNotImplemented": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "RequestHeaderSectionTooLarge": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "ServerSideEncryptionConfigurationNotFound": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "SlowDown": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "SseCBlockedAccessDenied": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "Store": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "StreamUpload": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "UnexpectedContent": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "UnsupportedStreamingToken": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "UploadPartCopyInvalidRange": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "UploadPartCopyMissingUploadId": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "UploadPartCopyPreconditionFailed": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "UploadPartMissingUploadId": "deferred: not admitted by scoped Put/Get/Protocol contract",
      "VersionNotFound": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "WrongRegion": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage",
      "XAmzContentSHA256Mismatch": "policy/selector referenced: checked profile, stage and evidence decide allowance; not coverage"
    }
  }
}
```
<!-- scoped-runtime-baseline:end -->

</details>
