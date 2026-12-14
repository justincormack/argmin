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

## Record a healthy baseline

The [test driver](../s3-tests/src/bin/history_record) starts one or two
coordinators on separate loopback listeners sharing one local storage
cluster and a single PG. The default is two. Each run needs a new directory.

```sh
out=$(mktemp -d)
cargo run -q -p s3-tests --bin history_record -- "$out/one" --local 1
cargo run -q -p s3-tests --bin history_record -- "$out/two" --local 2 --seed 7 --bytes 4096
cargo run -q -p s3-history -- "$out/two/history.json"
cargo nextest run -p s3-tests --bin history_record
```

For a dedicated external test cluster, replace `--local 2` with one or two
`--endpoint https://host:port` arguments. Use direct origins serving the same
namespace. Distinct URLs alone cannot establish which coordinator handled
each request. Supply `AWS_TEST_ACCESS_KEY`, `AWS_TEST_SECRET_KEY` and
`S3_HISTORY_SERVER_BUILD` (a nonsecret build identifier). Set `AWS_TEST_REGION`
if outside `us-east-1`, `S3_TEST_BUCKET_PREFIX` for the test account and
`S3_TEST_TLS_CA_CERT_PATH` for a private CA. The driver creates a fresh bucket,
writes and deletes objects and removes the bucket after saving the run.
Bucket setup and teardown use the SDK outside the measured interval.

The workload uses signed path-style requests with transport retries disabled
and a 30-second deadline per attempt. It races overwrites on two keys,
checks absence after deletes, reads a separate control key during deletes
and finishes with GET and HEAD on all keys through every frontend.
`--bytes` accepts 64 through 4194304, default 4096. The first 32 bytes
are SHA-256 of `run_id:seed:key:write_sequence` in UTF-8, with decimal
integers. Hash each previous block to produce the next and trim to length.
The seed defaults to 1. Each new bucket supplies a distinct run ID.

Keep both files together. The recorder checks the in-memory history and
replays `history.json` from disk. The companion `run.json` contains build and
topology information, attempt timings in monotonic nanoseconds, request and
host IDs when available, payload digests, transport diagnostics, coverage,
and the checker report. Join attempts on `id`, the one-based invocation
position. The end position is `finish_event`. No signing headers are saved.
The longest gap spans time without an expected response within the workload,
including the first and last intervals. Progress requires the expected status
and a valid response for that operation. A missing-object GET needs a 404
with `NoSuchKey` for the requested key. A 404 with `NoSuchBucket` or a
200 without a required ETag counts as a failure. The dedicated local
listeners return HTTP 500 responses so the recorder can save the failure.

A passing run needs a legal history, an identical replay report, all expected
responses, overlapping PUT intervals on both hot keys and, for two frontends,
cross-frontend races and ordered reads after another frontend's uncontested
PUT. Overlap is measured at the client. A lost PUT may be legal and still
fail the healthy gate. The driver buffers events until the workload finishes,
so keep it outside any process being stopped. Recovery is unmeasured here.

## Lose a PUT reply after publication

Run the [local process harness](../../scripts/uat-s3-tests) on a Linux host.
It builds a debug-only fault hook, starts two storage processes on Unix
sockets and serves S3 over two loopback HTTPS frontends. Each iteration uses
a fresh second frontend, a fresh baseline bucket and a fresh fault bucket.
The first frontend and both storage processes stay up across iterations.

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-frontend-exit --data-dir "$out" --repeat 5
cargo run -q -p s3-history -- "$out/history-1/baseline/history.json"
cargo run -q -p s3-history -- "$out/history-1/history.json"
```

The harness keeps the data directory even on failure. Use a new directory
for every invocation. Each `history-N/` contains the following evidence.

| File | Purpose |
| --- | --- |
| `scenario.json` | Fault boundary, topology, participants and budgets declared before traffic. |
| `baseline/` | Healthy two-frontend run. The harness stops here if its gate fails. |
| `frontend.log` | Exiting process log with PID, bucket, key, received body digest, committed placement and release acknowledgement. |
| `history.json` | Eight attempts including the uncertain PUT. Replay takes this file alone. |
| `run.json` | Recorder report with safety verdict, attempt timings, fault evidence, survivor requests and `recorder_passed`. |
| `result.json` | Authoritative scenario verdict with recorder exit status and the PID and liveness of each required participant. |

The second frontend exits with status 86 after committing the single-segment
PUT to `history-exit` and retrieving its committed placement, before building
the response. The hook requires the `test-history-frontend-exit` feature,
debug assertions and an exact match on the designated bucket and key.
Only the child receives that bucket setting. After logging publication, it
waits on a private pipe. The recorder polls the PUT while waiting up to 20
seconds for the marker. It verifies the PID, bucket, key, SHA-256 of the
in-flight request, metadata and payload routes and shard locations. It
checks that the PUT is still pending before releasing the child to exit.
The child logs acknowledgement before exiting. An early disconnect, a
timeout or missing evidence leaves the boundary `unexercised`.

In `run.json`, `faults[0].release` gives the attempt ID and the supervisor's
verification and release times within that attempt. The client observes a
lost response and never retries the write. The recorder allows five
seconds after the client result to observe child exit. `exit_check_ns`
records when the supervisor checked process status. The handshake
establishes the ordering. The lost PUT remains in `failed_attempts` even
on a passing run.

The survivor budget starts when the client detects the lost reply. Within 30
seconds, the survivor must serve GET and HEAD of the published object,
GET of the control object, then PUT and GET of a new object. The gate also
requires the published bytes and stable placement of the target and control.
The offline checker sees only client evidence, so a legal ordering can
still fail this scenario.

Use **`result.json` → `passed`** for each iteration. After the recorder
returns, the [parent harness](../../scripts/_history-frontend-result.sh)
checks that the surviving frontend and both storage processes are live
children of the harness. It saves all three checks even if the recorder
failed. A missing final result cannot pass. A successful `recorder_passed`
on its own covers only the recorded workload. Participant logs are in
`$out/logs/`.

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

- `unsent` requires proof of no dispatch. The recorder uses Hyper's
  `is_connect()` for connection failures such as refusal. Include these
  attempts as no-ops. The recorder's own timeout cannot prove non-dispatch.
- `lost` on PUT or DELETE means the effect is optional and may occur once
  at any point after invocation. Its finish records client uncertainty.
  Bind an unknown PUT ETag to the first successful observation of that value.
- `invalid_response` records invalid headers or malformed S3 error XML.
  `truncated` records a failure consuming the body after receiving headers.
  Both, along with lost reads, other HTTP outcomes and missing finishes, are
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
