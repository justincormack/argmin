<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Offline S3 history checker

Run from the repository root. No credentials, server or network endpoint are
needed. The second example deliberately exits with status 1.

```sh
cargo run -q -p s3-history -- crates/s3-history/fixtures/legal-late-put.json
cargo run -q -p s3-history -- crates/s3-history/fixtures/violation-reversal.json
cargo nextest run -p s3-history
```

Both examples start with PUT A, followed by PUT B with a lost reply. In the
[first](fixtures/legal-late-put.json), the reads return A then B. The checker
finds order `[1, 3, 2, 4]` because B can take effect after the first read.
In the [second](fixtures/violation-reversal.json), the reads return B then A.
The second read completes at event 8. No operation could restore A by then.

| Exit | Result | Interpretation |
| --- | --- | --- |
| 0 | `legal` | At least one ordering per bucket/key explains all observations. Each witness lists attempt IDs in order and any omitted uncertain attempts. |
| 1 | `violation` | All orderings for the reported key failed. `failing_prefix` is an inclusive, one-based event position. `blocked` gives one example mismatch from the search. |
| 2 | `inconclusive` | Input, unsupported observations or resource limits prevented a verdict. File, argument and decoding errors go to stderr. |

The checker visits `(bucket, key)` pairs in lexical order and stops at the
first violation. It searches for the earliest failing prefix **for that
key** within the state budget. Event numbers refer to the original trace.
For example, if key `z` fails at event 2 and key `a` fails at event 4 in the
same bucket, the report names `a` and event 4.

The checker assesses safety only. It can accept a run of entirely unsent
requests. Workload coverage, wire-level validation and recovery progress need
separate evidence as described in the [testing plan](../../plans/distributed-correctness-testing-plan.md).

## Trace contract

Use `s3-unversioned-empty-v2` only for a fresh namespace with versioning never
enabled, initially absent keys, full access including listing, and no writers
or lifecycle changes outside the trace. Only unconditional whole-object
operations are supported. See [the fixtures](fixtures) for complete inputs.

The `events` array gives one supervisor's event order across frontends. Append
an `invoke` before dispatch with a unique numeric `id`, numeric `logical` ID,
frontend, bucket, exact key and request. Reuse the logical ID only for retries
of identical input, including bytes. Give each retry its own physical ID.
A request has a `method` and only PUT also has a `body`. Encode all request
and response bodies as standard padded Base64 strings, with no whitespace.
For example, the byte `0xff` encodes as `"/w=="`. The checker rejects v1
traces and numeric byte arrays. Replay retains the decoded bytes of the
whole trace in memory, so size workloads by total payload as well as count.

Each attempt needs exactly one `finish` with its ID and outcome. For
`kind: "http"` the recorder must have consumed the complete response. Capture
the numeric `status`, exact object bytes in `body` (use `""` for no payload),
opaque `etag`, object `length` and decoded S3 `error` code where applicable.
The recorder must validate framing and error XML before projecting these
fields. The checker cannot infer a missing request from a dropped pair of
events. Preserve raw diagnostic evidence separately.

| Request | Accepted complete HTTP result | Model |
| --- | --- | --- |
| PUT | 200 with nonempty ETag and empty response body | Replace bytes and ETag. |
| DELETE | 204 with empty body | Become absent, including on repeat deletion. |
| GET | 200 with ETag, length and exactly that many bytes | All three must agree with the current value. |
| HEAD | 200 with ETag and length, empty body | Compare only the two headers. |
| GET / HEAD | 404 with `NoSuchKey` for GET, no error body for HEAD | Observe absence. |

These projections follow the repository's [object CRUD compatibility tests](../s3-tests/tests/object_crud.rs).
A zero-byte object is present. No checksum or identity is inferred from an
ETag. Two values can share an ETag, so GET still compares the complete bytes.

- `unsent` requires proof of no dispatch. Include it as a no-op.
- `lost` on PUT or DELETE means the effect is optional and may occur once
  at any point after invocation. Its finish records client uncertainty.
  Bind an unknown PUT ETag to the first successful observation of that value.
- `truncated`, lost reads, other HTTP outcomes and missing finishes are
  inconclusive. Do not label a returned error as a lost reply.

## Bounds and evidence

The library searches each key independently. It tries an operation only
when it began before the earliest remaining definitive response. This
preserves real-time constraints while allowing overlaps to reorder. Memo
entries include remaining attempts, the current writer and its observed ETag.
Only unused uncertain mutations may be omitted when the search succeeds.

Limit histories to 64 attempts per key, including retries. The default
100,000-state budget is shared across keys and prefix diagnosis. Append
`--max-states N` to the replay command to change it. If prefix diagnosis
exhausts the remaining budget after an exhaustive violation, the checker keeps
the shortest prefix it already proved impossible. The prefix includes all
invocations up to the cut. Pending writes can take effect without knowledge
of their eventual responses. Never split a key into independent windows to
circumvent a bound.

[Reference tests](tests/reference.rs) compare against six literal permutations
for each of 15 possible interval arrangements and 1,000 operation triples.
[Replay tests](tests/replay.rs) check the CLI, witness orders, uncertainty,
metadata, invalid inputs and limits. Fixture names encode expected verdicts.
