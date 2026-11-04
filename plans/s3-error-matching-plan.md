# S3 Operation Error Matching Plan

> Roadmap status: **Active** as of 2026-10-28. Effective-operation classification,
> an initial rendering-boundary inventory, and the pinned Smithy baseline are implemented; see
> [`plans/README.md`](README.md#active-plan-inventory).

Design status: implementation started; runtime contracts are not yet enforced.

## Progress (2026-10-28)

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
- Next: extend the exact-renderer inventory beyond these initial error families,
  including common-protocol and other oracle provenance. Then connect effective identities to the
  dispatcher-owned context and streaming lifetimes. Classification is not yet
  consumed by runtime rendering; the baseline does not enforce wire contracts.

## Problem

`ServerError` currently combines internal failures with all public S3 errors, and its S3 code
and HTTP status are selected globally. This makes it possible for an operation to return a
public error that is valid somewhere in S3 but impossible for that request. Regressions have
included conditional errors escaping from unconditional operations and storage overload being
reported as `OperationAborted`/409 instead of `SlowDown`/503.

We want an explicit, reviewable contract for the errors each request may expose, without
duplicating that contract throughout storage and coordinator helpers.

## Effective Request Kind And Contract Selection

Associate one static error contract with an **effective request kind** and the relevant parsed
request properties. Exhaustively classify effective request kinds as either:

- `SmithyOperation`, which maps one-to-one to an S3 Smithy operation
- `ProtocolOnlyOperation`, for routed S3 protocol surfaces that have no Smithy operation, such
  as CORS `OPTIONS`

The effective request kind is selected after all routing discriminators have been parsed,
including headers that distinguish Smithy operations sharing one HTTP route. In particular,
routed `PutObject` is refined to Smithy `PutObject` or `CopyObject`, and routed `UploadPart` is
refined to Smithy `UploadPart` or `UploadPartCopy`, before contract selection. Protocol-only
kinds have explicit protocol/AWS-oracle provenance rather than a fabricated Smithy mapping.

Do not pass a caller-selected runtime error set through internal operations. The dispatcher
selects the contract so a helper cannot select a more permissive one. The effective request kind
becomes part of the request execution context and is retained by streaming workers and response
bodies until they terminate.

The contract identifies:

- the effective Smithy operation or explicit protocol-only operation
- the request stage: routing, authentication, validation, operation execution, request-body
  handling, embedded-result rendering, or committed response streaming
- request properties that alter the legal set, initially conditional versus unconditional and
  buffered versus streaming
- the exact public renderer identity, including S3 code, HTTP status, message/body template,
  XML declaration behavior, required headers, and resource/argument fields
- the response channel: ordinary XML, headers-only, `DeleteObjects` per-entry error, an error
  embedded after a successful `CompleteMultipartUpload` response has begun, or committed-stream
  transport abort
- the provenance of each allowed error: Smithy-modeled, common S3 protocol/authentication, or
  observed and pinned by an AWS oracle test

An operation-only set is insufficient. For example, `DeleteObject` can be conditional or
unconditional, and allowing `ConditionalRequestConflict` for the whole operation would not
catch the original class of regression.

`S3WireErrorKind` identifies a complete AWS response shape, not merely a code/status pair. For
example, missing-`uploadId` renderers for `UploadPart` and `UploadPartCopy` remain distinct when
their XML declaration or other body details differ.

## Rendering Boundaries

There is no single final error-rendering boundary today. Inventory every route,
authentication, buffered-dispatch, streaming-prepare, streaming-body, embedded-result, and
response-body exit. Replace direct generic rendering with one private contract-aware rendering
module. Raw error response constructors must not remain callable from request handling code.

Before response headers are committed, the renderer validates the stage-bound error against
the selected contract and renders the exact response shape. After successful headers are
committed, an ordinary S3 error cannot replace the response. A response-body failure then uses
the distinct `CommittedResponseAbort` channel, which records diagnostics and terminates the
stream. AWS protocols that deliberately encode an error in a successful response, such as
`CompleteMultipartUpload`, use an explicit embedded-error channel and renderer instead.

In tests and debug builds, a disallowed pre-commit error is an invariant failure. In production
it emits a structured diagnostic and becomes `InternalError`, rather than being guessed into a
nearby allowed error. A disallowed post-commit failure emits the invariant diagnostic and aborts
the response transport because its status and headers can no longer be replaced.

## Smithy Baseline And AWS Extensions

The AWS S3 Smithy model is a baseline, not a complete wire-error specification. In the pinned
AWS SDK model, operations such as `DeleteObject` and `CompleteMultipartUpload` have no modeled
operation errors even though AWS observably returns authentication, validation, contention,
and conditional errors. These appear to SDK users as unmodeled errors.

Generate and commit an operation/error manifest from a pinned AWS S3 Smithy model. Tests must
require:

1. every routed effective request kind is exhaustively classified as Smithy or protocol-only
2. every Smithy effective operation has exactly one Smithy operation mapping
3. every protocol-only operation has an explicit contract and protocol/AWS-oracle provenance
4. every applicable modeled error is present, or has an explicit unsupported/not-applicable
   annotation
5. every allowed non-modeled error has common-protocol or AWS-oracle provenance
6. no unexplained error is added to an operation contract

The generated manifest is test/build input only and must not add a production Smithy dependency
or require network access in CI.

## Stage-Bound Cause-To-Wire Matching

An allowed-set check cannot distinguish two errors that are both legal for an operation, and
it cannot recover provenance from an already constructed `SlowDown` or `OperationAborted`.
Cause-sensitive wire errors must therefore be unforgeable. Replace freely constructible public
variants with a closed internal cause and an opaque, stage-bound error envelope. Only the
central mapper may turn that cause into an `S3WireErrorKind`; its fields and constructors remain
private to the mapping/rendering module.

The envelope carries:

- the effective request-kind identity
- an authoritative failure-stage token minted by the request transition that owns that stage,
  rather than a caller-supplied stage enum
- the closed internal cause classification and retained diagnostic source
- the mapped exact renderer identity

Every transition into routing, authentication, validation, durable execution, request-body
handling, embedded-result rendering, or committed response streaming supplies its own private
stage token. This proves coarse stage and set membership: an error legal only during execution
cannot be emitted during authentication merely because both appear in the overall contract.

A stage token does **not** prove precedence between checks within one stage. The generic mapper
must not claim otherwise. Where exact same-stage precedence matters, use one of these
operation-specific mechanisms:

- a private failure-point/typestate proof minted only after the prerequisite checks completed
- centralized candidate resolution that receives all relevant request facts and validation
  outcomes, then selects an error from an oracle-pinned partial-order policy

Some AWS precedence is not linear. `CompleteMultipartUpload`, for example, has competing upload
existence, XML, part-order, ETag, checksum, condition, and expected-size failures. Its behavior
must remain pinned by an oracle matrix; only precedence represented by explicit failure-point
evidence or candidate resolution is claimed as runtime-enforced.

The centralized mapping contract initially covers these important internal causes:

| Internal cause | Public result |
| --- | --- |
| metadata command or ordinary request contention | `OperationAborted`/409 |
| overlapping conditional mutation | operation-specific `ConditionalRequestConflict`/409 or `PreconditionFailed`/412 |
| capacity or admission resource exhaustion | `SlowDown`/503 |
| failed request precondition | `PreconditionFailed`/412 |
| corruption, invariant, unclassified transport, database, or storage failure | `InternalError`/500 |

Mappings may be operation- and stage-specific where AWS behavior differs. Internal callers
return closed semantic causes; they cannot construct `SlowDown`, `OperationAborted`, or a
conditional renderer directly. The mapper preserves its diagnostic cause so tests can verify
the cause, authoritative stage, and final wire result. Tests assert exact precedence only when
the envelope also carries operation-specific failure-point evidence.

## Implementation Slices

### 1. Contract And Renderer Inventory

- Introduce stable `EffectiveRequestKind`, `SmithyOperationKind`, `ProtocolOnlyOperationKind`,
  exact-renderer `S3WireErrorKind`, request stage/profile, response-channel, and provenance
  types.
- Inventory every header/query discriminator, prove each Smithy kind maps one-to-one to a Smithy
  operation, and explicitly classify protocol-only kinds.
- Inventory current errors and every direct renderer, including streaming preparation and
  response-body failures after headers have been committed.
- Import the pinned Smithy baseline and record explicit common/oracle extensions.
- Add exhaustive tests so a new route or effective request kind cannot omit its classification
  and contract.

### 2. Closed Causes And Stage Envelopes

- Introduce the closed internal cause classification and opaque mapped-error envelope.
- Make cause-sensitive wire kinds constructible only by the central mapper.
- Mint authoritative private stage tokens at request state transitions and carry the effective
  request kind and stage through streaming workers and response bodies.
- Add compile-time/module-boundary tests preventing direct construction of cause-sensitive wire
  errors or caller-selected stage envelopes.

### 3. Contract-Aware Rendering

- Replace every direct rendering exit with the private contract-aware renderer.
- Give pre-routing failures a separate protocol contract because no operation exists yet.
- Validate `DeleteObjects` item errors and multipart embedded errors at their distinct rendering
  boundaries.
- Treat post-header GET/body failures as committed-response aborts, never replacement HTTP 500
  responses.
- Add negative regressions proving an unconditional request rejects conditional errors and an
  operation cannot return an unrelated public error.
- Mechanically reject new calls to raw error response constructors outside the rendering module.

### 4. Cause Mapping

- Centralize contention, conditional, overload, and internal-failure conversions.
- Add table-driven tests for `(effective request kind, stage, request profile, internal cause) ->
  exact renderer identity`.
- Specifically pin metadata contention as 409 and resource exhaustion as 503 wherever AWS
  permits those outcomes.

### 5. Operation-Specific Precedence

- Inventory operations where multiple legal failures compete within one coarse stage.
- Preserve existing AWS oracle matrices as the source of truth, including non-linear outcomes.
- Add private failure-point proofs or centralized candidate resolution only where the runtime
  implementation can establish the required prerequisite facts.
- Do not describe oracle-tested precedence as runtime-enforced unless the corresponding evidence
  is carried to the mapper.

### 6. Typed Hotspot Results

After closed cause mapping and runtime enforcement are complete, further narrow broad semantic
cause results into operation-specific result enums on mutation paths that have produced
recurring mistakes:

- `PutObject`, `DeleteObject`, and `DeleteObjects`
- `CopyObject`
- multipart creation, upload, copy, completion, and abort
- conditional object metadata/tag/ACL mutations

Shared internal helpers may continue to return closed semantic internal causes. Conversion into
an exact public renderer occurs once through the central mapper. Operation-specific result enums
for all read-only operations are optional, but the closed cause envelope and contract-aware
renderer are mandatory for every request path.

## Completion Criteria

- Every routed effective request kind is exhaustively classified and has a contract.
- Every Smithy operation kind maps one-to-one to Smithy; protocol-only kinds such as CORS
  `OPTIONS` have explicit protocol/oracle provenance without a Smithy mapping.
- `CopyObject` and `UploadPartCopy` select contracts distinct from their shared HTTP routes.
- The pinned Smithy comparison and all explicitly annotated extensions are mechanically tested.
- Every rendering exit, including streaming and committed response bodies, is inventoried and
  contract-aware.
- Cause-sensitive renderer identities and failure stages cannot be caller-constructed.
- Conditional errors cannot escape from an unconditional request profile.
- Resource exhaustion cannot be rendered as ordinary metadata contention, and vice versa.
- Errors are checked against their authoritative coarse stage and exact renderer shape,
  including XML/header differences.
- Same-stage AWS precedence remains pinned by oracle matrices and is runtime-enforced only where
  operation-specific failure-point evidence or candidate resolution proves it.
- Disallowed pre-commit errors fail loudly in tests and fail closed with diagnostics in
  production; disallowed post-commit errors terminate the transport with diagnostics.
- AWS oracle tests remain authoritative for observed behavior missing or contradicted by the
  Smithy model.

## Working Rendering Inventory

Temporary implementation inventory, 2026-10-28. This records current behavior,
not an enforced error contract. Symbol names below are search anchors in
`crates/server-http/src/http/` unless stated otherwise.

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

| Boundary / symbols | Current exit | Required contract treatment |
| --- | --- | --- |
| `serve::handle`: request admission before routing | `error_with_ids(SlowDown)` | Pre-operation protocol/admission failure; cannot require an operation identity yet. |
| `serve::handle`: streaming route selection, request construction, chunked-mode parsing, body collection, worker join failure | Direct `error_with_ids`, generic InternalError fallback | Distinguish routing, validation, request-body, and internal worker failure. Retain service family where known. |
| `HttpFrontend::handle_s3_request` / `handle_service_request` in `mod.rs` | Route/auth errors, generic dispatch errors | Central contract-aware boundary; preserve region hints, CORS enrichment, request IDs and HEAD body suppression. |
| `handle_options_request` | Generic errors, forbidden, CORS-specific XML | Protocol-only preflight contract, including missing origin/method, missing bucket/config, unmatched rules. |
| `dispatch_routed_on_admitted_route` | Mostly `Result<S3Response, ServerError>` | Execution and validation failures currently share one result; stage evidence must originate at transitions, not at rendering. |
| Conditional branches in frontend dispatch | `not_modified`, `precondition_failed_with_ids`, delete-marker response/header amendments | Explicit headers-only / conditional shapes; not all non-success responses go through generic error rendering. |
| `dispatch_delete_objects` → `S3Response::delete_objects` → `xml::delete_objects_result_xml` | HTTP success with per-entry errors | Validate each item's cause and wire identity separately from whole-request failures; quiet mode does not suppress item errors. |
| CompleteMultipartUpload dispatch arm | `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` returned as Rust **Ok responses**, with HTTP 404/400 and chunked XML | Specialized pre-commit 4xx renderers that bypass the `Err` boundary, not errors embedded after successful HTTP headers. Preserve existing statuses, precedence matrix and framing. |
| CompleteMultipartUpload successful-response embedded errors | No such channel identified in the current dispatch arm; the specialized errors above are pre-commit 4xx | Separately inventory/implement the AWS successful-response embedded-error channel where applicable; do not infer it from Rust `Ok(S3Response)`. |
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

### Remaining first-slice work

- Done: pinned Smithy source, generated operation/error manifest, offline
  regeneration, source hash and independent Rust consistency tests. Model membership
  and injectivity are checked; applicability and exact wire shapes remain below.
- Done: explicit applicability annotations for every modeled error on routed
  operations, with completeness and reference checks. Unsupported capabilities
  remain unsupported, not silently modeled as equivalent errors.
- In progress: inventory current ServerError variants into exact renderer identities,
  with stage/profile/channel and per-error provenance; no permissive default sets.
  Missing-uploadId and invalid-partNumber ordinary/copy shapes, plus the pre-operation
  missing-partNumber 405, ordinary/completion NoSuchUpload and the three completion
  part-error constructors, the two MalformedXML declaration variants and three
  cause-specific checksum renderers, two UploadPartCopy source-error shapes, and
  GetObject 412/304 XML/headers-only identities and unsatisfiable-range 416, plus
  ListObjectsV2 missing-bucket 404, PutObject oversized-key 400 and GetBucketPolicyStatus
  missing-policy 404 and PutObject website-redirect metadata overflow 400 are
  inventoried with literal local tests and scoped AWS evidence. The metadata oracle
  accepts exactly two size-field orders; the local identity remains exact.
  PutObject SSE-C missing-key/missing-key-MD5 shapes also have literal local tests
  and scoped strict-status AWS evidence, as does PutObject SSE-C wrong-algorithm
  InvalidEncryptionAlgorithmError with its echoed ArgumentValue. PutObject default-
  blocked SSE-C AccessDenied also has a cause-specific literal identity and scoped
  strict-status AWS evidence (the oracle permits variable caller-principal text).
  Four CreateMultipartUpload checksum-configuration InvalidRequest shapes have
  distinct fixed-message literals and scoped strict-400 AWS evidence, separate
  from completion. CreateBucket MissingNamespaceHeader also has an independent
  fixed Header-bearing literal and scoped strict-400 AWS evidence for the existing
  account-regional-name/no-header oracle. The ordinary-name/account-regional and
  account-regional-name/global InvalidNamespaceHeader causes now have distinct
  Header-only versus Header/HeaderValue literals and scoped strict-400 AWS
  evidence too. Account-suffix and region-suffix InvalidBucketNamespace also have
  distinct Message/BucketNamespace literals and scoped strict-400 AWS evidence;
  these do not assign the separate existing/missing-name masking profile or other
  namespace failures. Three ordinary S3 protocol-only CORS preflight identities
  (missing bucket, no configuration, no origin match) now have distinct literal
  AccessForbidden/403 bodies and scoped strict-status AWS evidence. Other CORS
  profiles and S3 Control remain unassigned. PutObject InvalidRedirectLocation
  also has an independent message/body literal and strict-400 AWS evidence for
  the no-leading-slash relative redirect profile only. The three
  part-error and two completion-checksum oracle
  assertions accept 400/200 envelopes and do not prove channel identity. Remaining
  renderers are not yet covered.
- Connect classification to dispatcher-selected execution context and streaming
  lifetimes. The initial classification API is not yet runtime enforcement.
- Introduce stage/profile/channel types together with their first actual consumers;
  do not add unused placeholder types or claim caller-supplied enums prove stages.
- Mechanically guard raw constructor access once all exits have been migrated.
