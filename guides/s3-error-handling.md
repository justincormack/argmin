<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# S3 Error Handling

Status: active guidance and source audit. This guide separates AWS's documented
contract, Argmin's current implementation, and intended behavior not yet fully
implemented. It does not itself change any wire response or storage protocol.

The implementation audit below is against commit
`6d52997b54caf3c213a9f6df6c06390c7ac103fc`. The
[S3 error matching plan](../plans/s3-error-matching-plan.md) tracks runtime migration
using the cause-sensitive distinctions here: pressure, positively identified
semantic conflict, and publication uncertainty require separate evidence and tests.
Existing contention classifications do not prove that these causes are equivalent.

## Evidence And Its Limits

Use these evidence categories explicitly:

- **AWS documented:** an API reference or guide states the behavior. Rare errors
  do not have to be reproduced experimentally before we can follow that contract.
- **Model/client evidence:** structured model traits, documentation traits, and
  concrete SDK parsing/retry code establish what they actually express. An SDK's
  willingness to parse an error does not prove operation applicability.
- **Observed:** a particular local or AWS test exercised and asserted the behavior.
  A local injected failure is not an AWS observation, and passing a helper that
  accepts multiple statuses does not identify which status AWS returned.
- **Argmin policy/inference:** our explicit interpretation where AWS does not expose
  its internal cause. Keep this distinct from an AWS guarantee and record gaps.

Exact messages, XML fields, headers, framing, precedence, and response channel need
separate evidence. A code/status definition is not a complete renderer contract.
The working renderer inventory remains in the existing plan, not in this guide.

## What AWS Documents

### InternalError Is Retryable And May Have An Ambiguous Outcome

[AWS error best practices][best-practices] explicitly says:

> If Amazon S3 returns an InternalError response, retry the request.

It also says a PUT returning InternalError might have processed: a subsequent GET
can retrieve either the old or updated value. Thus **500 InternalError is not a
promise of no mutation, nor a signal that clients will not retry**. Retryability
and knowledge of the mutation outcome are separate properties. Retries of writes
are not automatically exactly-once, especially with versioning.

### SlowDown Represents Pressure, Not A Promise Of Autoscaling

The same guide describes protection against resource over-consumption and says
reducing the request rate decreases or eliminates SlowDown errors. The
[performance guide][performance] also documents 503 SlowDown while S3 scales to a
higher request rate. The [error catalogue][error-catalogue] defines SlowDown as
503, with the description "Reduce your request rate."

Argmin can correctly use this pressure signal without AWS-style dynamic resource
allocation. Backoff reduces pressure on our finite queues, locks, storage workers,
and admission capacity. AWS does not specify a mapping from an implementation's
particular mutex timeout or retry budget to a public error; that part is our policy.

### ConditionalRequestConflict And PreconditionFailed Are Different Outcomes

The [PutObject reference][put-object], specifically its `If-Match` and
`If-None-Match` descriptions, documents:

- A specified precondition does not hold: **412 PreconditionFailed**.
- A conflicting operation occurs during the conditional upload:
  **409 ConditionalRequestConflict**.
- For `If-Match` conflict, fetch the ETag and retry; for `If-None-Match` conflict,
  retry the upload.

The [conditional-write guide][conditional-writes] gives concrete concurrency
examples and distinguishes retrying PutObject from restarting a multipart upload.
These operation-specific instructions must not be replaced by a generic "409 is
retryable" rule. A request having condition headers is not sufficient evidence
that an arbitrary storage/admission failure is a conditional conflict.

### OperationAborted Is Documented, But Not A Universal Contention Response

The error catalogue defines **409 OperationAborted** as:

> A conflicting conditional action is currently in progress against this resource.
> Try again.

Both [PutObjectTagging][object-tagging] and [PutBucketTagging][bucket-tagging]
explicitly list this error. Their input models have no `If-Match`/`If-None-Match`
members. Consequently, the wording does **not** establish that the failing request
must supply an HTTP condition header. It also does not reveal AWS's internal lock,
transaction, or conflict mechanism.

This documents a possible error, not a requirement to create such a failure in our
implementation. If we can serialize/retry a tagging mutation correctly, we need
not manufacture OperationAborted. If that work times out due to congestion, our
intended pressure response is SlowDown, not an operation-name-based 409 override.

The sources inspected do not establish a specific OperationAborted case for
ordinary PutObject. Its absence from the operation's documentation is not proof
that AWS can never return it. Equally, its presence in the general catalogue is
not permission to use it for any non-timeout failure.

## What The Model And Clients Establish

### Smithy Membership Is Incomplete Wire Evidence

The [pinned model](../crates/server-http/tests/fixtures/s3-smithy/model.json) has
SHA-256 `57431518807d8565e103b9bcc8f2610950e725645e28374e746bdf8e300cc37a`
and upstream revision `44d6380d22c14bd5c89c59ceafcda7bc4da5b6f7`.

Its structured PutObject errors are EncryptionTypeMismatch, InvalidRequest,
InvalidWriteOffset, and TooManyParts. The service has no inherited errors, and
SlowDown, OperationAborted, PreconditionFailed, and ConditionalRequestConflict
are not standalone modeled error shapes. Nevertheless:

- PutObject request-member documentation explicitly describes 409/412 conditions.
- Tagging-operation documentation explicitly describes OperationAborted.
- The generic `Error.Code` member documentation lists OperationAborted/409,
  SlowDown/503, and PreconditionFailed/412. This is a generic error container,
  not an operation-wide permission list.

Do not discard documentation traits, or infer impossibility from missing typed
errors. Documentation and model prose can share an upstream source; agreement
between them is not an independent AWS experiment.

### SDK Parsing And Retrying Are Separate Decisions

The inspected workspace versions are `aws-sdk-s3` 1.156.0, `aws-runtime` 1.10.2,
and `aws-smithy-runtime` 1.16.2:

- The [PutObject parser][rust-parser] preserves unmodeled error codes in generic
  error metadata rather than rejecting them.
- The [AWS error-code classifier][rust-aws-retries] explicitly treats SlowDown as
  throttling. The [HTTP-status classifier][rust-status-retries] retries 500, 502,
  503, and 504 by default.
- PutObject's operation retry configuration additionally recognizes InternalError
  as transient. It does not add OperationAborted or ConditionalRequestConflict;
  neither is in those default AWS throttling/transient lists, and 409 is not in
  the default HTTP retry list.

[Botocore standard retry code][botocore-retries], inspected at commit
`ddaf46e8bfed119924359798579bfdd343bf3739`, similarly recognizes SlowDown and
503, but does not include either conflict code in its default transient or
throttling lists. This is not a claim about every SDK version, custom policy,
legacy mode, body replayability, or remaining retry quota.

**Changing 503 to 409 can change whether a client automatically retries.** AWS's
instruction to "try again" is not proof of automatic SDK retries. Conversely,
InternalError must not be used in the belief that it prevents a client retry.
The [SDK retry guide][sdk-retries] describes this distinction between throttling,
transient, and non-retryable failures.

## Intended Argmin Behavior

1. **Internal congestion/timeouts:** use **503 SlowDown** for internal admission,
   queue, lock, and bounded retry-work exhaustion attributable to pressure. Do not
   select 409 just because the implementation calls the condition "metadata
   contention", or because the operation is tagging. This is the intended policy,
   not a claim that all current producers already comply.
2. **Non-timeout errors:** lack of a timeout is not sufficient reason for
   **409 OperationAborted**. Preserve the actual semantic result: missing key,
   access denial, failed precondition, invalid input, or internal failure. A
   conflict response needs a positively identified resource conflict and an
   operation-specific contract, not just an internal optimistic-validation miss.
3. **Conditional writes:** retain the documented distinction between an evaluated
   false condition (412), an established conflicting conditional mutation (409
   ConditionalRequestConflict), and unrelated overload (503). Retain a positively
   established conflict through cleanup; do not let the presence of conditions
   turn every expired work budget into a conditional error.
4. **Internal failures:** corruption, invariants, and unclassified failures remain
   **500 InternalError**, with diagnostic causes retained. Do not call arbitrary
   I/O or database errors congestion merely to make them 503.
5. **Outcome knowledge and transport commitment remain separate:** a timeout alone
   does not prove a mutation was not applied. Preserve exact-command recovery,
   reservations, cleanup ownership, and publication state. An ordinary committed
   response-body failure, such as a failed GET body, cannot replace the status or
   append a new S3 error document; terminate transport with diagnostics instead.
   An operation-defined embedded-error channel is different:
   [CompleteMultipartUpload][complete-multipart] can send HTTP 200 headers before
   processing finishes, then report an error in that response body. Such an error
   uses the operation's explicit embedded-error contract and renderer, not a
   replacement response or an ordinary stream-abort mapping. Committing successful
   HTTP headers does not necessarily commit a successful operation result.

### Publication Uncertainty Is A Separate Correctness Constraint

The [metadata command protocol](metadata-command-stream.md) currently requires
outcome-unconfirmed and certain irrevocable/dependency-convergence failures to
remain internal errors, not SlowDown. Confirmed publication returns its committed
result; deferred cleanup must not replace it with an error.

Unknown mutation outcome is not evidence of a conflict and must not select either
409 error. Distinguish uncertainty about whether our command applied from inability
to inspect the latest state after our command was safely abandoned. The former
requires exact-command confirmation and, if unresolved, InternalError with recovery
ownership retained. The latter can preserve an already established
ConditionalRequestConflict when the operation’s retry budget expires. The mapper
therefore needs both the semantic cause and publication knowledge; neither a timeout
nor the presence of condition headers establishes them.

Do not implement the timeout policy by overriding those states in a generic error
mapper. Where a timeout crosses this boundary, preserve the existing recovery
protocol and classify publication/outcome knowledge explicitly. Whether to expose
503 for any of these uncertainty cases needs a separate correctness decision;
this guide does not authorize changing that protocol.

The older protocol guide's phrase "explicitly retryable S3 error" must not be read
as saying InternalError is non-retryable: AWS explicitly recommends retrying it.
The meaningful distinction is outcome knowledge and retained recovery ownership,
not a guarantee that using 500 will stop retries.

## Current OperationAborted Producers And Non-Timeout Inputs

This is a source audit of the **current implementation**, not an endorsement of
all mappings or a list of newly established AWS cases. Ordinary PutObject's
[direct/stream conflict mappers](../crates/server-core/src/coordinator/put.rs)
use SlowDown or conditional-specific conflict, not OperationAborted.

| Current path | What currently selects OperationAborted | Timeout versus other inputs |
| --- | --- | --- |
| PutBucketTagging | `map_bucket_tagging_mutation_failure` accepts storage-owned `ConflictingPendingTagging` evidence when a different pending tag mutation targets the same bucket execution generation | The conflict excludes this request's publication. Retry-budget pressure selects SlowDown; command-log contention without target proof stays opaque. |
| PutObjectTagging | `map_object_tagging_mutation_failure` accepts storage-owned `ConflictingPendingTagging` evidence when the pending command and checked request differ only in their tag post-image | The conflict excludes this request's publication. Retry-budget pressure selects SlowDown; unclassified contention stays opaque. |
| Bucket deletion/write drain | `BucketWriteDrainFailure::from` maps store metadata contention and `MetadataError::is_command_contention()` to its OperationAborted kind; coordinator preserves it | Can originate from non-timeout reservation/stale-command rejection as well as exhausted contention budgets. |
| CompleteMultipartUpload | Commit stale-snapshot/metadata-contention failures trigger bounded reauthorization; terminal reauthorization returns OperationAborted if the upload is still in progress, or if reauthorization itself returns SlowDown | The final in-progress check can succeed without timing out, but is reached after the stale-snapshot retry budget is exhausted. Not evidence of an immediate non-timeout 409 policy. |
| Multipart completion fallback mapper | `map_multipart_completion_failure` maps `StaleSnapshot` to OperationAborted | A non-timeout input to the mapper; the normal completion loop intercepts it and retries first. The mapping alone does not prove an immediate client-visible exit. |

Source anchors:

- [Bucket coordinator](../crates/server-core/src/coordinator/bucket.rs):
  `map_bucket_write_drain_failure`,
  `map_bucket_tagging_mutation_failure`,
  `put_bucket_tags_on_admitted_route`.
- [Object metadata coordinator](../crates/server-core/src/coordinator/object_metadata.rs):
  `map_object_tagging_mutation_failure`, `put_object_tags_on_admitted_route`.
- [Multipart coordinator](../crates/server-core/src/coordinator/multipart.rs):
  `map_multipart_completion_failure`, `complete_multipart_upload_on_admitted_route`.
- [Storage errors](../crates/storage/src/error.rs):
  `StoreError::operation_failure_class`, `MetadataError::is_command_contention`,
  `BucketWriteDrainFailure::from`, `BucketSnapshotLoadFailure::from_action_failure`,
  `ObjectMetadataMutationFailure::from_action_failure`,
  `MultipartCompletionFailure::from_object_pg_action`.
- [Work budgets](../crates/storage/src/cluster/core.rs): `RequestWorkBudget::check`
  and `sleep_after_contention`; [storage-node admission](../crates/storage/src/storage_node_server/admission.rs):
  `acquire_with_deadline`.

There are real **non-timeout inputs** to these classifications: conflicting
already-applied log positions, occupied pending-command slots, conflicting/missing
reservations, stale write commands, and changed multipart completion snapshots.
However, broad command-log and reservation failures are internal concurrency
mechanisms; many are retried or reauthorized before returning. They do not, by
themselves, establish an AWS-visible OperationAborted case. The tagging paths
require the narrower pending tag conflict proof described above. Some
missing-reservation cases may need to be classified as invariants rather than
resource conflicts; inspect their owners.

The [coordinator regressions](../crates/server-core/src/coordinator/core_tests.rs)
include `put_bucket_tagging_command_log_conflict_without_target_proof_stays_opaque`,
`put_object_tagging_command_log_conflict_budget_exhaustion_maps_to_slow_down`,
`tagging_mutation_conflict_requires_producer_owned_evidence`,
`delete_bucket_begin_request_maps_command_log_conflict_to_operation_aborted`, and
multipart command-log/version-reservation conflict tests. They inject local
conflicts and pin current outcomes. The
[bucket producer regression](../crates/storage/src/cluster/local/tests/bucket_commands.rs)
and [object producer regression](../crates/storage/src/cluster/local/tests/object_commands.rs)
separately prove the pending tag conflicts and their publication exclusion.
Independent wire and AWS precedence regressions for tagging remain open in the
matching plan.

## Follow-Up Work, Not Implemented By This Guide

- Implement the matching plan's cause-sensitive requirements without inventing an
  ordinary PutObject OperationAborted producer to meet a test gate.
- Separate timeout/pressure, resource conflict, stale snapshot requiring
  reinspection, conditional mutation conflict, and publication uncertainty before
  any conversion discards that provenance.
- Remove any remaining timeout-to-409 operation-name overrides in separately
  reviewed runtime changes, preserving operation-specific successful/terminal
  outcomes and recovery.
- Decide which remaining non-timeout conflicts warrant 409, which should retry
  internally, and which are invariants. No blanket non-timeout-to-409 rule is
  approved by this audit. Keep tagging OperationAborted available as documented
  evidence, not as a behavior we must manufacture.
- Exercise the semantic producers with deterministic hooks and full request paths.
  Pin exact response shapes separately; no rare AWS race reproduction is required
  merely to accept explicit AWS documentation.

[best-practices]: https://docs.aws.amazon.com/AmazonS3/latest/developerguide/ErrorBestPractices.html
[error-catalogue]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_Error.html
[performance]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html
[put-object]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html
[complete-multipart]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
[conditional-writes]: https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
[object-tagging]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html
[bucket-tagging]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketTagging.html
[sdk-retries]: https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
[rust-parser]: https://docs.rs/aws-sdk-s3/1.156.0/src/aws_sdk_s3/protocol_serde/shape_put_object.rs.html
[rust-aws-retries]: https://docs.rs/aws-runtime/1.10.2/src/aws_runtime/retries/classifiers.rs.html
[rust-status-retries]: https://docs.rs/aws-smithy-runtime/1.16.2/src/aws_smithy_runtime/client/retries/classifiers.rs.html
[botocore-retries]: https://github.com/boto/botocore/blob/ddaf46e8bfed119924359798579bfdd343bf3739/botocore/retries/standard.py
