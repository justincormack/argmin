# S3 Operation Error Matching Plan

> Roadmap status: **Active** as of 2026-10-28. Effective-operation classification,
> an initial rendering-boundary inventory, and the pinned Smithy baseline are implemented; see
> [`plans/README.md`](README.md#active-plan-inventory).

Design status: implementation started; runtime contracts are not yet enforced.

**Sequencing revision (approved):** retain the classification,
Smithy baseline and 41 exact-shape identities, but stop treating additional standalone
renderer families as the next milestone. The next deliverable is the integrated
[runtime path milestone](#2-next-milestone-integrated-runtime-path), with inventory
closure proceeding against the finite checklist below. This revision does not
implement runtime changes.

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
- Approved next milestone: dispatcher-selected context, private stage ownership,
  closed causes, central mapping and contract-aware rendering on a complete buffered/
  streaming runtime path, with negative regressions for conditional leaks and
  contention/overload confusion. Extend snapshots only against the explicit coverage
  checklist, prioritizing identities consumed by this milestone. The 41 identities
  measure scoped serialization evidence, not runtime enforcement or a percentage of
  total errors. Classification currently has no production consumer; public cause-
  sensitive ServerError construction and raw rendering still permit the original
  regression classes.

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
| admission, queue, lock, capacity, or bounded retry-work exhaustion attributable to pressure | `SlowDown`/503, not a conflict merely because the internal class says metadata contention |
| positively identified conflicting conditional mutation | `ConditionalRequestConflict`/409 where the operation-specific contract supports that cause; condition headers alone are insufficient |
| positively identified resource conflict supported by an operation-specific OperationAborted contract | `OperationAborted`/409; neither a non-timeout internal conflict nor the operation name alone establishes this cause |
| evaluated false request precondition | `PreconditionFailed`/412, distinct from a conflicting conditional mutation |
| publication uncertainty or irrevocable/dependency-convergence failure | preserve exact-command recovery, reservations and cleanup ownership; retain the existing protocol's `InternalError`/500 policy pending a separate correctness decision, not a generic timeout-to-503 override |
| corruption, invariant, unclassified transport, database, or storage failure | `InternalError`/500 |

Apply the distinctions and evidence limits in the [S3 error handling guide](../guides/s3-error-handling.md).
A stale snapshot or optimistic-validation miss may require internal retry/reinspection rather
than a public conflict. Do not manufacture OperationAborted for ordinary PutObject or require
condition headers for an operation-specific OperationAborted contract such as tagging. A 500
neither prevents client retries nor guarantees no mutation; retryability does not establish
publication knowledge. Mappings may be operation- and stage-specific where AWS behavior differs.
Internal callers return closed semantic causes; they cannot construct `SlowDown`, `OperationAborted`, or a
conditional renderer directly. The mapper preserves its diagnostic cause so tests can verify
the cause, authoritative stage, and final wire result. Tests assert exact precedence only when
the envelope also carries operation-specific failure-point evidence.

## Implementation Slices

The sequence below supersedes inventory-first completion of the old slices. Do not
finish every snapshot before exercising the runtime architecture, and do not land
unused context/token types as a substitute for an integrated path. All final
completion criteria still apply to every operation and channel.

### 1. Retained Foundations And Finite Coverage Baseline

- Retain the implemented `EffectiveRequestKind`, `SmithyOperationKind`,
  `ProtocolOnlyOperationKind`, pinned Smithy baseline/applicability and independent
  renderer snapshots. Introduce wire identity/profile/channel types with their
  production consumers in milestone 2, not as standalone scaffolding.
- Inventory every header/query discriminator, prove each Smithy kind maps one-to-one to a Smithy
  operation, and explicitly classify protocol-only kinds.
- Inventory current errors and every direct renderer, including streaming preparation and
  response-body failures after headers have been committed.
- Import the pinned Smithy baseline and record explicit common/oracle extensions.
- Add exhaustive tests so a new route or effective request kind cannot omit its classification
  and contract.

### 2. Next Milestone: Integrated Runtime Path

**Implementation checkpoint (uncommitted; acceptance incomplete).** Dispatcher-selected
ordinary PUT/GET contexts, private stage transitions, retained mapped XML/304 envelopes,
and an owned committed-stream abort channel are integrated. GET preflight runs before
handoff; later reads wait for accepted successful headers, nonempty payload and an
underlying flush. Response completion, transport completion and synchronous-worker
completion retain shared admission independently. Native regressions cover credential
region, small non-final chunks, admitted CORS, first-record corruption, verified EOF,
worker panic with partial delivery, and cancellation with detached synchronous work.

Condition evaluation now retains the actual predicate/candidate and a sealed
execution/subject association: raw 412/304 variants or another request's evaluation
cannot borrow the current context. Both PUT body modes exercise failed If-Match and
If-None-Match (412) and absent If-Match subjects (404), with readback and session cleanup.
Conditional-conflict projection also requires its originating write execution, logical
subject and predicate. Storage distinguishes retry-work pressure from observed mutation
and publication uncertainty. A published/recovered competing command alone does not
prove a change since evaluation. Stream finalization compares the current validator,
not the reclaimable null-version identity; equal validators do not prove equal object
identity and cannot by themselves authorize conflict.

Native dispatcher-to-wire producer regressions now cover actual request-admission
wait exhaustion; buffered observation and pending-drain retry-work exhaustion after
successful owner cleanup; and durable-stream retry-work exhaustion without an observed
subject change (503). Real competing writes, fresh loaded snapshots and exhausted work
exercise both PUT workflows: observed mutation plus excluded publication is 409 only
for the bound conditional profile, and 503 for the unconditional profile. Socket
stream tests exceed the segment threshold, including failed predicates (412/404), so
these exercise durable finalization rather than the small-body direct-PUT optimization.
Direct PUT additionally retains already established mutation evidence at later exhausted
loop checks, contention sleeps, observation retries, deferred pending drains and definitely
uninstalled pending-install retries, alongside
the actual budget and original observation rather than replacing them. Deterministic
same-content competing overwrites keep If-Match true while changing generation: eight
native late-exit/profile cases initially pinned conditional 409 versus unconditional 503;
the additional pending-install cases now also cover both profiles with and without prior
mutation (twelve cases total). A real pending-slot transaction is rejected before commit
and rolled back before its definitive failure reaches the install retry owner; own-command
may-have-applied confirmation/recovery is left unchanged. These cases check unchanged
winner bytes and source diagnostics. An opaque read-only receipt observes the actual
candidate's staging before invalidation and verifies all shard rows/files plus generation
and bucket-write reservations are removed after exclusion; it captures no request,
admission or publication/recovery capability.

Round-5 remediation also covers the nested abandonment-observation budget exit.
The real exhausted budget retains its original retryable observation. Only after
successful caller cleanup does the existing owner add publication exclusion and
sticky mutation; published/uncertain/recovery outcomes and cleanup-error precedence
remain unchanged. Four additional actual-workflow cases cover both profiles with
and without prior same-ETag generation mutation. A real unrelated pending PUT is
held before apply while its abandonment-inspection reply is lost; after authoritative
NotPublished classification it settles before caller cleanup. Tag-only snapshot
invalidation supplies a control that cannot mint mutation evidence. These cases pin
the original transport diagnostic, mapped-source destruction, both objects' bytes,
and physical/generation/bucket-reservation cleanup.

The nested-exit audit now includes the actual transitive helpers, not just six fault
points: abandonment observation/classification; fresh installation/drain (definitely
uninstalled versus may-have-applied); same-subject and unrelated recovery waits;
ordinary/abandoned/late-conflict pending drains; and semantic-projection drain outcomes.
Raw budget propagation from observation/drain helpers now passes through the same
post-cleanup owner augmentation. Exact matching-command completion, safe-abandonment
reinspection and pending uncertainty retain their existing publication/recovery owners;
cleanup and integrity failures are not replaced with retry/conflict errors. The bounded
mechanical baseline pins this owner and these budget-returning helpers, without
claiming transitive whole-program reachability.

A post-primary-apply fault also exercises exact-command confirmation for both workflows
and conditions: confirmed publication returns the original 200 and committed bytes,
not a newly evaluated failed condition. The stream snapshot deadline exit applies only
to an uninstalled candidate; an existing exact command retains its confirmation and
recovery owner after budget expiry.

Review remediation adds real HEAD suppression, detached CORS-worker retention, typed
admission timeout ownership, and conversion-fallback retention of the actual conversion
error and any prior mapped source through final transport flush/cancellation. These are
local deterministic fault/lifetime observations, not fresh AWS observations.

The mapper now seals status, IDs, contract association, diagnostics, semantic headers and
exact serialized bytes (a fixed-size SHA-256 fingerprint avoids a second XML allocation).
Conversion checks the actual carrier before Hyper handoff; binding violations use the
central debug-panic/production-opaque policy and retain the prior source through transport
flush/cancellation. Allowed post-selection enrichment remains CORS and one transport-owned
connection-close field, not arbitrary object or framing headers. Existing early-rejection
regressions exposed duplicate close decisions; the shared close helper now emits one field.
An actual blocked synchronous preparation/cancel regression also observes indivisible
admission until worker/task-result destruction, without inventing a worker failure. The
prepared context places its contract/admission after route, cleanup and authorization
resources in declaration/drop order.

The physical shard-write producer matrix now injects storage-owned capacity, expired-route
and unclassified I/O faults at actual shard-write attempts for both PUT modes/conditions;
it checks 503 versus opaque 500 and physical cleanup. This is controlled failure injection,
not a resource-exhaustion stress test or an AWS observation. Eight additional cases expire
actual apply/confirmation/abandonment work deadlines after durable pending installation.
The production recovery owner derives OutcomeUnconfirmed or RecoveryOwned; tests pin 500,
retained exact pending command, shard rows/files, generation and bucket reservations, and
successful authorized recovery without reevaluating the original condition. Settlement
checks pending/reservation retirement and committed-byte readback.

Actual pre-commit worker joins now retain the original Tokio JoinError in the sealed
mapped envelope. The outer buffered worker uses a dispatcher-written receipt, not a
caller-selected replacement contract after unwinding; all five ordinary PUT worker joins
also retain their actual failure. Real socket tests cover dispatch/preparation/direct PUT/
session/append/finalize panics and session cleanup. Gated Hyper tests additionally prove
original join/source and indivisible admission ownership after body drop through final
flush or cancellation, including buffered PUT's two profiles. Legacy workers outside
this slice remain later migration work. Compiler-negative privacy documentation tests
and the native source-boundary/baseline guard below supplement these runtime tests.

Post-milestone permission correction: the former shared validation-error group admitted
write-only identities under GET and parser errors under execution/authentication. The
checked allowlist now binds each group to its effective PUT/GET operation, actual
producer stage and, where relevant, body mode. Read/write SSE-C header parsing remains
shared only at Validation; upload metadata belongs to PUT Validation; checksums and
chunk/trailer failures belong to their buffered-validation or streaming-body owners.
Buffered GET's real reject_streaming_fallthrough errors remain explicitly admitted.
Coordinator write-encryption NotImplemented remains valid at Execution for both PUT
body modes; unused legacy aliases are rejected. A complete stage/profile matrix for
the former shared group includes positive producer permissions and negative cross-stage,
cross-operation and body-mode cases. Socket fault regressions alongside the conditional
provenance tests inject write-only redirect/tagging and read-parser sources into real
GET Execution: production policy returns literal opaque 500 XML while retaining the
original source, not a sealed unrelated 400. This is local contract evidence, not a new
AWS behavior claim or broader operation-channel completion.

The adjacent specialized authorization group is also separated from generic
AccessDenied/NoSuchBucket: ACL-not-supported and SSE-C-blocked denials originate in
PUT coordinator authorization (Execution for both body modes), not GET or route
Admission. Object-lock protection originates in retention updates/protected deletes,
not ordinary PUT/GET, and is rejected by these contracts. The stage/profile matrix
pins both the specialized restrictions and unchanged generic authorization permissions;
the GET socket rejection regression includes all three specialized sources and checks
literal opaque 500 XML with original source retention. This closes a remaining
permission gap, not a regression introduced by the validation-group correction.

Pre-operation intake now has a neutral checked Protocol context with bounded sources:
Routing admits the actual S3 router's invalid bucket/key/URI/request/method errors;
RequestParsing admits request-construction InvalidRequest; RequestBody admits buffered
GET intake InvalidRequest/MaxMessageLengthExceeded. These carry no selected-operation
receipt, write execution, predicate or conditional-conflict authority. PUT oversized-key
rejection uses the actual router result before reading the body; ordinary streaming PUT
header failures and real-classified buffered GET intake failures map at their actual
owners. Buffered dispatcher S3 routing errors also map there. UploadPart preparation,
other routed operations and non-S3 services stay in their explicit legacy channels.
Six real serve_connection/handle/dispatcher cases, each gated at final underlying flush
and cancellation (twelve cases), assert profile/stage/identity, literal existing XML and
headers, no parsing of HTTP-looking unread body bytes as a second request, and retained
source/admission after Hyper drops its response body. The source inventory now recognizes
these protocol sources instead of calling KeyTooLongError/InvalidURI deferred. The first
admitted final workspace run found a genuine missing transitive routing source: the URI
decoder's InvalidURI was not in the original protocol allowlist, so the existing local
invalid-percent-encoding integration test triggered an invariant. The correction adds
only that explicit Routing source/identity, a sixth gated case and source-guard producer
checks that include the actual strict decoder. The guard refuses to rebaseline a routing
producer source absent from the checked Routing arm. Local headers tests pass 61/61;
the selected invalid-percent-encoding AWS oracle passes 1/1 (status/code compatibility,
not evidence for local fault/lifetime behavior). No final validation approval was recorded
for the failed full run; a fresh review and full validation are required.

The subsequent complete workspace run reached all 9728 selected tests: 9714 passed
and fourteen failed (six default-profile skips). Seven STS failures shared one new
intake-classifier bug: an STS-only endpoint entered the S3-family router before the
existing STS body-limit/dispatcher boundary. The classifier now explicitly excludes
STS-only listeners, is independently pinned, and has a direct endpoint-boundary test;
all fifteen local STS tests pass. The other seven failures were diagnosed retained
MetadataCommandRetryWorkExhausted values in older bucket-delete, stream-create and
delete-marker tests. Those assertions now pin the actual context and complete neutral
budget fields plus the unchanged legacy contention class, without changing production
behavior or removing any publication, retry, recovery, reservation or integrity checks.
The affected three storage test modules pass 191/191; focused intake/guard tests pass
3/3 and Clippy is clean. This complete run was not waived or counted as acceptance;
fresh independent review and final validation remain required.

**Closure gate at this checkpoint:** independent review of these latest corrections
and acceptance evidence, followed by current ordered final validation. The component
regression now passes HTTP/core 2270/2270 and the broadened selected direct/stream/
command-recovery storage set 427/427; compiler privacy examples pass 3/3. Four focused
round-5 tests (including stage authority and the source guard) pass, and the new
abandonment/protocol tests additionally pass four repeated iterations of their fourteen
workflow/transport cases. The broader storage selection exposed an older UploadPart
assertion expecting synthetic contention: it now pins the retained actual budget/context,
unchanged legacy contention disposition and absence of invented scoped publication or
mutation evidence, preserving all original cleanup/publication/retry checks. Strengthened
physical-fault diagnostic assertions also pass in the current HTTP/core run. A fresh selected AWS
`test_put_object_if_match` passes, but does not establish injected faults/recovery behavior.
The first broad regression exposed premature client-EOF release assertions; the tests
now await a last-field mapped-owner destruction signal, not EOF or a transport callback
while that source is still owned. Foreground snapshot retries may legitimately occur
before installation; the recovery cases separately require zero post-install snapshot
reevaluations and an unchanged snapshot count throughout exact-command settlement. The
41-identity serialization inventory below is not relabelled as semantic runtime coverage. Existing selected AWS observations do not
establish all local fault, cancellation or lifetime behavior. No storage-wire protocol
change or uncertainty-policy change is part of this implementation.

**Approved bounded scope:** ordinary PutObject (not CopyObject), both buffered
request dispatch and streaming PUT preparation/body/finalization, conditional and
unconditional profiles. Include GetObject's successful streamed response as the
necessary companion for committed-response lifetime proof: a streaming PUT consumes
an incoming body but does not by itself exercise a failing outgoing read stream.
GetObject's contract must cover the selected read path through response termination,
not just attach a context to a synthetic body. Pre-operation admission/routing
failures use a separate protocol context; never guess PutObject before classification.
CopyObject, POST Object and UploadPart remain explicitly pending, not aliases of PUT.

Source anchors motivating this scope:

- `dispatch_routed_on_admitted_route` contains buffered PUT validation/execution;
  `prepare_streaming_put` currently mixes authentication, validation and admission
  in one `Result<StreamingPutContext, ServerError>`.
- `finalize_streaming_put` retains `ctx.cond` and storage admission through execution;
  `serve::error_response` still renders a raw error with no operation/stage context.
- `S3HyperBody::streaming` moves a ReadHandle to a blocking worker;
  `poll_frame` forwards worker errors and `drop` records completion/cancellation.
  These lifetimes must own context, not borrow stack-local dispatcher state.

Deliver this as one coherently integrated change, internally decomposed as needed:

1. The dispatcher consumes `effective_request_kind`, derives conditional facts from
   the parsed request and selects a closed contract. Distinguish request-body mode
   from response-body mode; neither is a caller-selected permissive error set.
2. Stage-owning transitions mint private capabilities for authentication, validation,
   execution and request-body handling. Separate the currently mixed prepare result
   at its actual failure points; wrapping its returned ServerError in a stage enum
   at the final boundary is not authoritative stage evidence.
3. Migrate reachable pressure, semantic conflict, failed-precondition and publication-
   uncertainty producers to distinct closed semantic causes with retained diagnostic
   sources and outcome knowledge. Only the central mapper constructs cause-sensitive
   wire identities/envelopes. Do not infer semantic cause from an already selected
   public code, broad metadata-contention class or storage/IO catch-all. Preserve
   recovery ownership and the existing uncertainty policy; a status mapping is not
   a storage-protocol fix.
4. Route every failure exit reachable within the scoped paths through the contract
   boundary, including specialized responses returned as `Ok`. Bring the scoped
   identities and common auth/protocol failures under explicit provenance. No
   wildcard permission, blanket legacy-error pass-through, or silent conversion of
   valid-but-unmigrated S3 errors to 500 may stand in for complete scoped migration.
   Other operations can retain a visibly isolated legacy boundary temporarily;
   migrated paths must not reach it or directly construct cause-sensitive errors.
5. Move owned context through streaming preparation, ingest workers, finalization,
   rejection/drain, response conversion and outgoing body workers. Commitment is an
   explicit irreversible transition owned by the response/transport boundary, not
   inferred from Rust `Ok`, `S3Response::stream`, or first body polling alone.
   Before commit, use the selected ordinary/headers-only response; after commit,
   record an abort with context and terminate transport, never render replacement XML.
6. Preserve wire IDs, HEAD suppression where shared code is touched, CORS enrichment,
   framing, checksums, unread-body retention, cancellation and cleanup ownership.
   Error work must not introduce a new durability/concurrency protocol.

Acceptance gates (all required before this milestone is called complete):

- Production entry-to-exit tests use real dispatcher-selected profiles and actual
  semantic-cause seams, not a manually supplied operation/profile/stage tuple alone.
  Cover buffered PUT and streaming PUT with and without conditions.
- Inject a conditional-only cause on an unconditional path: invariant failure in
  test/debug, fail-closed InternalError plus structured diagnostic in production
  mode. A conditional profile must still receive its independently pinned permitted
  result. Profile selection itself is tested against parsed condition headers.
- On buffered and streaming PUT, deterministically exercise positively identified
  conflicting conditional mutation, evaluated false preconditions, and unrelated
  pressure at their reachable execution/admission points. Assert the operation-
  specific 409 ConditionalRequestConflict, 412 PreconditionFailed and 503 SlowDown
  identities (including semantic headers) with diagnostic causes retained. Pressure
  includes admission/capacity and lock/retry-work exhaustion, including producers
  previously grouped as metadata contention. Condition headers must not turn
  unrelated pressure into a conditional conflict. Separate pre-operation admission
  from operation execution rather than fabricating stages.
- Separately exercise publication uncertainty on both PUT body modes through the
  real recovery owner. Assert retained exact-command recovery, reservations and
  cleanup ownership, the existing protocol's outcome-unconfirmed InternalError
  policy, and confirmed publication's committed result. Neither 409 nor 503 may
  erase outcome knowledge or replace recovery; 500 is not a no-mutation or no-retry
  guarantee. Any proposed uncertainty-policy change needs a separate correctness
  decision, not an acceptance-test expectation changed in isolation.
- Require OperationAborted only for a positively identified semantic cause supported
  by the effective operation's contract. Do not introduce an ordinary PutObject
  producer to satisfy this gate, infer 409 from non-timeout conflict alone, or
  reuse tagging's documented contract as permission for PUT.
- Compile-time/privacy or module-boundary tests reject forged stage capabilities,
  mapped envelopes and direct cause-sensitive wire construction on migrated paths.
  A source/structural guard rejects raw-renderer escape routes in those paths.
- Deterministically coordinate request-worker failures before commit, rejection with
  unread body, and GET response-worker failure after successful headers and partial
  delivery. Assert no second status/XML body, correct terminal diagnostics and
  retained identity/profile through worker completion. Cover successful EOF, client
  cancellation and drop; use barriers/hooks, not unit-test sleeps.
- Exercise debug invariant handling and production fail-closed/abort behavior through
  testable policy seams; do not rely on debug-only panic tests for the production
  guarantee. Preserve existing AWS compatibility tests; run relevant selected AWS
  oracles for changed mappings, not the full external suite by default.
- Require independent review and final fmt → Clippy → full nextest validation using
  the repository's load/same-user admission gate. Any missing cause/provenance or
  response-commit ownership evidence is an explicit blocker, not a permissive default.

This proves the chosen runtime path, not all operations or response channels.
DeleteObjects per-entry and successful-response multipart embedded errors remain
mandatory later milestones; pre-commit completion constructors do not satisfy them.

### 3. Expand Contract-Aware Rendering Against The Checklist

- Replace every direct rendering exit with the private contract-aware renderer.
- Give pre-routing failures a separate protocol contract because no operation exists yet.
- Validate `DeleteObjects` item errors and multipart embedded errors at their distinct rendering
  boundaries.
- Treat post-header GET/body failures as committed-response aborts, never replacement HTTP 500
  responses.
- Add negative regressions proving an unconditional request rejects conditional errors and an
  operation cannot return an unrelated public error.
- Mechanically reject new calls to raw error response constructors outside the rendering module.

### 4. Complete Cause Mapping Across Remaining Paths

- Extend milestone 2's central pressure, semantic-conflict, failed-precondition,
  publication-uncertainty and internal-failure conversions to every remaining path;
  do not defer the first actual mapper until after broad rendering migration.
- Add table-driven tests for `(effective request kind, stage, request profile, internal cause) ->
  exact renderer identity`.
- For every remaining producer, distinguish pressure (503 SlowDown), positively
  identified conditional conflict (operation-specific 409 ConditionalRequestConflict),
  evaluated false precondition (412), and publication uncertainty with preserved
  recovery ownership and the existing protocol policy. Broad metadata contention
  and non-timeout failure are not public semantic causes.
- Require 409 OperationAborted only where an operation-specific contract supports
  the positively identified semantic cause; documented tagging applicability does
  not require condition headers or a manufactured failure. Test full request paths,
  including internal retries/reinspection, rather than inferring client-visible
  behavior from an immediate mapper input.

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
  contract-aware. A mechanically checked selector/exit denominator has no unexplained pending
  S3 entries, stale entries or unclassified raw calls; snapshot totals alone cannot satisfy this.
- Every authoritative oracle-backed identity has a checked semantic binding to an executed
  full-shape assertion and explicit request facts, not merely an existing source anchor.
- DeleteObjects per-entry, successful-response embedded-error and committed-abort channels each
  have contract/lifetime tests distinct from ordinary and specialized pre-commit XML.
- Cause-sensitive renderer identities and failure stages cannot be caller-constructed.
- Conditional errors cannot escape from an unconditional request profile.
- Pressure cannot be rendered as semantic conflict merely because of metadata-contention
  classification or condition headers. Positively identified conditional conflict, false
  preconditions and publication uncertainty have distinct full-path tests; recovery ownership
  and outcome knowledge survive mapping. OperationAborted requires an operation-specific
  contract supporting the semantic cause, not merely a non-timeout conflict.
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

### Finite coverage checklist and closure gate

This checklist separates **serialization evidence**, **runtime migration**, and
**oracle semantic agreement**. Covered below means only the named scoped snapshot;
all runtime boundaries in the preceding table are **pending**, including the
constructors whose serialization is covered. No S3 channel is declared unsupported
merely because it is not implemented. Separate-service rows are unsupported *by
this S3 contract's scope*, not unsupported service functionality.

The current 41 identities split into 35 ordinary XML, five specialized pre-commit
completion XML and one headers-only identity. DeleteObjects item errors, successful-
response embedded errors and committed aborts have no contract identity proof yet.
Existing formatter/unit tests elsewhere do not upgrade a row to contract coverage.

#### Renderer/selector worklist

The entries below enumerate the present selector/helper families rather than
pretending that 41 is a denominator. Symbols are in response.rs/xml.rs unless
qualified. A grouped row must be split into individually tracked selectors,
operation/profile/channel assignments and direct call sites by the closure check;
coverage of one family member never clears the others.

| Family / explicit selector or entrypoint | Serialization evidence now | Outstanding work |
| --- | --- | --- |
| `no_such_bucket_error_xml`; `no_such_key_error_xml` | Covered: ListObjectsV2 missing bucket only; pending: missing key/delete marker | Other bucket profiles; ObjectNotFound/DeleteMarkerHit and masking; runtime contracts |
| `invalid_argument_error_xml`, `_no_decl`, `invalid_part_number_error_xml` | Covered: ordinary/copy missing upload ID and invalid part numbers, PutObject SSE-C missing key/MD5 | InvalidArgumentValue, InvalidSseCustomerKeyMd5, MissingSseCustomerAlgorithm and every other argument/profile assignment |
| `put_multipart_upload_method_not_allowed_error_xml` | Covered: pre-operation missing partNumber 405 | Protocol context/Allow preservation and runtime guard |
| `no_such_upload_error_xml`; five `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` constructors/XML helpers | Covered in scoped fixtures | Remaining ordinary operation/profile assignments and all specialized dispatch exits; these are pre-commit 4xx |
| `error_xml_with_host_id` selector variants | Covered: InvalidRedirectLocation, selected InvalidRequestHostId initiation causes, MalformedXML, SSE-C blocked cause (special inline XML); pending: AnonymousApiAccessDenied, BlockPublicPolicyAccessDenied, generic AccessDenied/ObjectLockProtectedAccessDenied and auth access denial, InvalidPolicyDocument, IncompleteBody, MissingContentLength, MalformedTrailerError, IllegalVersioningConfiguration | Split every variant/profile even when helper/code is shared; close full body/header/provenance and runtime mapping |
| `error_xml_with_region`; WrongRegion inline shape | Pending | Header-credential region, WrongRegion and region-hint/header behavior |
| `error_xml_with_bucket_namespace`; `namespace_header_error_xml` | Covered: CreateBucket account/region mismatch, missing namespace header and two namespace-header conflicts | Other name/header/body profiles and validation ownership |
| `invalid_encryption_algorithm_error_xml` | Covered: PutObject wrong SSE-C algorithm | Other operations/profiles; runtime validation |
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
| Successful-response CompleteMultipartUpload embedded-error renderer | Pending (no corresponding dispatch channel identified) | Establish AWS applicability and implement/validate explicit embedded contract; not cleared by five pre-commit constructors |
| `s3_control_*`, `s3_control_error_xml`, `s3_control_signature_does_not_match_error_xml`, `outer_empty_bad_request`, `sts_error`, `sts::into_response`; local debug endpoints | Unsupported by S3 contract scope | Preserve dedicated service/protocol provenance and prevent S3 fallback; no claim that these services are unsupported |

#### Scoped runtime mechanical baseline

`scripts/check-scoped-error-contracts` checks the source-derived baseline below;
the native `scoped_runtime_source_boundaries_and_exit_baseline` test runs it in
the normal suite. The pinned scope is every production contracts module (excluding
its test modules/controls) plus the named dispatcher, ordinary PUT, outgoing-body
and Hyper conversion functions in `http/mod.rs` and `http/serve.rs`, together with
the Direct PUT owner and its named nested budget/classification/installation/wait
helpers in storage. The current bounded baseline has 159 function entries, 98 named
rendering/handoff calls and 159 core/auth source enum members. Function
entries and named rendering/handoff calls are separate from source enum members,
the 41 serialization identities, runtime test cases and semantic oracle bindings.
An admitted source is **not** automatically covered. Deferred members explicitly
remain outside this slice's admitted set, not unsupported by the server or AWS.

Stage/profile/channel owners and runtime evidence for these entries:

| Source consumer group | Owner/profile/channel | Runtime evidence |
| --- | --- | --- |
| `Contract::selected`, dispatcher receipt, buffered `handle`/`put`/`get` | Actual effective PutObject/GetObject selection; checked Authentication/Admission/Validation/Execution; ordinary XML or checked empty 304 | `error_contracts{,_conditions,_write_conditions,_cors,_admission,_pressure,_mutation,_mutation_retry,_publication,_recovery,_shard_failures}.rs` |
| Streaming preparation and `serve` ordinary PUT preparation/session/append/finalize helpers | Selected ordinary PUT streaming body mode; preparation's checked Authentication/Admission/Validation consumers, RequestBody, Execution or actual Worker failure; ordinary XML | `error_contracts_{preparation,request_workers,stream_pressure,write_conditions,recovery,shard_failures}.rs` |
| `mapped`/`execution` and source selectors | Private checked authority, retained cause/publication/evaluation; ordinary XML/empty 304, legacy compatibility separately bounded | contract tests plus the producer cases above; existing conditional/region/chunk AWS oracles remain compatibility evidence only |
| Priming, outgoing body/transport, conversion/shape helpers | GetObject OutgoingPreflight versus irreversible CommittedBody; ordinary XML before commit, AbortStream after commit; ResponseConversion and intentional HEAD suppression distinct | `error_contracts_{workers,head}.rs`, `contracts/transport/tests/lifetime/{conversion,detached,request_worker}.rs` and transport tests |
| Preselection intake and buffered dispatcher route rejection | Neutral Protocol Admission/Routing/RequestParsing/RequestBody; explicit sources, ordinary XML; actual router classification is not an operation receipt | `error_contracts_{admission,protocol}.rs`; protocol tests run the actual production connection/handler and both final flush/cancel paths |
| Direct PUT owner and nested budget-returning helpers | Actual budget/observation retained; caller cleanup before exclusion/sticky mutation; uncertain or installed outcomes retain their exact-command owner | `error_contracts_{mutation_retry,abandonment,publication,recovery}.rs`, selected storage direct PUT/command recovery regressions |
| Mixed request intake and shared handoff | Explicit unmigrated operation/service paths coexist with checked protocol and operation consumers; function pins require review of changes at that boundary | early rejection, conversion and dispatcher regressions; not a claim that other operations have migrated |

The guard recognizes nested comments, literals/raw literals and delimiters, pins
module/function tokens, enumerates source error members, and lists named calls.
It self-tests added raw-renderer calls and misleading literal/comment examples. It also
pins the actual S3 routing producers and strict URI decoder, records their six source
variants, and rejects a missing checked Routing source even during baseline updates.
It rejects changed/missing/stale entries and raw rendering/cause construction in
pure scoped PUT/Get consumers; private stage/authority/envelope fields are also
checked. Module token pins catch edits/additions to helpers and macro definitions,
not merely matching call names. It does **not** expand macros, resolve arbitrary
aliases/dynamic calls, prove every helper's reachability or establish semantic
coverage. Those limitations require compiler privacy, the owner/consumer table,
production-path tests and independent review when updating this baseline. Mixed
legacy entry points are pinned rather than falsely declared raw-renderer-free.
The workspace-wide denominator below remains a separate incomplete worklist.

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

#### Mechanical denominator deliverable (workspace-wide work continuing)

The table is a reviewed worklist, **not yet a mechanically complete denominator**.
Before reporting a coverage percentage or declaring inventory complete:

1. Produce a deterministic source-derived list of every generic selector arm,
   including every ServerError/AuthError member routed through wildcard/fallback
   code/status/message logic; every specialized error constructor and error-bearing
   success serializer; and every direct rendering/transport exit in mod.rs, serve.rs,
   response.rs, xml.rs and service-specific adapters. Trace helper callers as well
   as names: generic success serializers can contain errors. Pin a reviewed baseline
   of those entries inside this working inventory, without a second plan file.
2. Join each entry to covered/pending/unsupported status, operation/protocol scope,
   stage owner, profile, response channel, exact fixture identity, runtime consumer
   and provenance evidence. Unsupported requires an explicit reason. Expand grouped
   rows above; no implicit "other errors" bucket can count as covered.
3. Add a completeness check that rejects new/missing/stale/duplicate entries and
   unclassified raw constructor/serializer call sites. Prefer exhaustive Rust
   matching and module privacy; where source scanning is necessary, pin its input
   scope and test detection with deliberately added selector/call-site examples.
   Explain macro/generated/indirect-call limitations rather than calling a regex
   count exhaustive. Update source baseline and inventory in the same change.
4. Track separate totals for source selectors, rendering exits, scoped identities,
   runtime-migrated entries and semantic oracle bindings. One helper may produce
   many identities and one identity may serve several explicitly assigned exits.
   No closure gate may use the 41 snapshots alone as the denominator.

Do not postpone the integrated path until all pending rows have snapshots. The
mechanical baseline/guard for its scoped exits is a milestone-2 acceptance gate;
workspace-wide denominator closure proceeds alongside it, then guards expansion.
Final completion requires zero unexplained pending S3 entries, all exits migrated,
and removal of raw access outside the rendering module. Every boundary in the
preceding boundary table must acquire its own checked exit entries, including
admission, routing/auth, buffered dispatch, preparation, ingest, rejection/drain,
finalization, response conversion, per-entry/embedded channels and body termination.

### Provenance strengthening before authoritative contracts

`assert_oracle_case_reference` checks anchor existence only. Passing it does not
prove the named test still asserts the recorded request profile, status or shape.
Retain independent literal snapshots, but do not promote anchor integrity to semantic
agreement. For each contract identity consumed by milestone 2 and subsequent paths:

- Bind a stable structured oracle case ID to explicit request facts, expected
  status/channel, semantic headers and complete literal shape/approved alternatives.
  Have the actual integration assertion consume that case declaration and return
  evidence identifying it; test that inventory bindings and asserted case sets
  agree exactly, with no stale, missing or unused case. Do not share production
  formatters as the sole expected value or discard independent literal anchors.
- Prove the oracle still executes a full shape assertion for that case; test that
  changing a declared profile/status/field or removing the assertion breaks the
  binding check. Request construction must agree with the declared facts; mere
  shared metadata beside unrelated request code is insufficient. Keep genuinely
  dynamic captures separate from fixed semantic facts.
- Record selected local/AWS runs and accepted variations, including the bounded
  MetadataTooLarge ordering exception. A source check cannot prove a fresh AWS
  observation; distinguish static binding, last observed run and unobserved cases.
- Split 400/200 completion alternatives into observed channel evidence before
  assigning runtime embedded-error applicability. Until then their body evidence
  stays qualified; stage, transport framing and precedence require separate proof.

### Retained evidence and remaining work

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
- **Next:** implement milestone 2's
  integrated PutObject buffered/streaming path and GetObject committed-body companion.
  Do not schedule another standalone ordinary-renderer family as the default next
  deliverable. Grow required snapshots/provenance alongside runtime consumers and
  close the finite coverage checklist in parallel.
- Introduce stage/profile/channel types together with their first actual consumers;
  do not add unused placeholder types or claim caller-supplied enums prove stages.
- Mechanically guard raw constructor access once all exits have been migrated.
