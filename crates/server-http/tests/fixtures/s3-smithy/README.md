# Pinned S3 Smithy error baseline

`model.json` is an unmodified snapshot of `aws-models/s3.json` from the
AWS SDK for Rust repository at the commit in `pin.json`:

https://github.com/awslabs/aws-sdk-rust/blob/44d6380d22c14bd5c89c59ceafcda7bc4da5b6f7/aws-models/s3.json

The upstream Apache-2.0 `LICENSE` and `NOTICE` are included here. The complete
model is retained so offline tests can independently compare the generated
manifest to the exact source, rather than trusting a lossy intermediate file.
It is test input only: neither the model nor manifest is linked into production.
There is no production Smithy dependency and tests never fetch from the network.

## Regeneration and updates

From the repository root, using Python 3 (standard library only):

```sh
./scripts/generate-s3-error-manifest
./scripts/generate-s3-error-manifest --check
```

The generator verifies the source SHA-256 in `pin.json` before writing anything.
To update the baseline, explicitly choose a new immutable upstream commit,
download that commit's `aws-models/s3.json`, verify/update its SHA-256 and the
repository/revision/path in `pin.json`, and preserve any updated license/notice.
Regenerate, review the operation/error diff and update applicability annotations
and wire contracts as needed. No update step runs automatically in CI.

The normal Rust unit suite independently checks the source hash, recomputes the
manifest projection, and verifies all effective Smithy identities are distinct
members of the pinned service's operation list. Python is only needed to
regenerate or check exact generated-file formatting, not to run Rust tests.

## Meaning and limits

`operation-errors.json` includes **every** operation referenced by the pinned S3
service, not just routed operations. It records full operation/error shape IDs,
error classification traits, and explicit `smithy.api#httpError` values. Absent
HTTP status traits remain `null`; in particular, the model's `NotFound` shape
does not explicitly declare a status. Service-level errors are recorded
separately from operation-level errors (currently none).

This is a baseline, not an allowed-wire-error set. For example, DeleteObject and
CompleteMultipartUpload have empty modeled sets, while PutObject contains errors
for directory-bucket append functionality. Membership alone does not establish
applicability to the server's supported request profiles. The hand-maintained
`applicability.json` inventory annotates each modeled error attached to a routed
Smithy operation, independently of the generated file. Completeness tests reject
missing, duplicate and stale annotations (including any service-level errors).

Each annotation has an explicit disposition, a scope explanation and checked
repository path/symbol references. `applicable` means there is a supported profile
where the error can occur, **not** that all profiles/stages may return it.
`unsupported` identifies missing capabilities, not a conforming implementation of
those capabilities and not permission to remap the error. `not_applicable` is
reserved for an explicit profile exclusion; no current entry uses it.

References point to current implementation or regression tests, not proof that
those tests have run on AWS. Reference resolution checks only that the cited
anchor exists. Neither it nor completeness checks prove the applicability claim;
changes to storage capabilities need human review of these reasons and the pinned
model documentation. Archived-object states and directory-bucket append/session
errors remain unsupported. The inventory does not introduce allowed runtime error
sets, supply common/oracle extensions, or certify full wire compatibility.

No HTTP status defaults, S3 error codes, XML templates, required headers, stages,
precedence, common-protocol errors or AWS-oracle extensions are inferred here.
In particular, a Smithy error shape name is not an exact public renderer identity.
The REST POST Object and OPTIONS surfaces are protocol-only and remain outside
this Smithy manifest.
