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

## Stop and return a storage replica

Run the paired process trial on Linux with Bash and Python 3.10 or newer
with SQLite support. Use a fresh output directory. Keep the cluster private
to this test. Other S3 requests invalidate the request counts.

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-storage-return --data-dir "$out" --repeat 3
python3 -B scripts/_history_storage_test.py "$out"
cargo run -q -p s3-history -- "$out/history-1-quiet/history.json"
cargo run -q -p s3-history -- "$out/history-1-traffic/history.json"
```

Each iteration uses two fresh unversioned buckets on one local authority,
one HTTPS frontend and three storage processes. Node 2 holds one of the
two EC 1+1 shards for the affected payload on PG 0. Its metadata PG 1,
the control object's payload PG 2 and metadata PG 3, and the bucket PG
all use nodes 0 and 1. The harness retains the buckets and disks for
inspection. Use the saved snapshots for earlier iterations.

The [recorder](../s3-tests/src/bin/history_record/storage_return.rs) and
[supervisor](../../scripts/_history-storage-return.sh) synchronize between
requests. Each `history-N-quiet/` and `history-N-traffic/` contains
`scenario.json`, `history.json`, `run.json`, the stopped process log and
seven [read-only snapshots](../../scripts/_history_storage.py).

| Snapshots | What happens between them |
| --- | --- |
| `before` and `down` | After two PUTs, terminate node 2 and verify its exit. |
| `down` and `outage` | In quiet mode, issue no S3 requests. In traffic mode, GET both objects and PUT and GET an independent key. Allow one second for background work. |
| `outage` and `returned` | Start node 2 with its original disk and wait for its listener. |
| `returned` and `quiet_end` | Sample serving counts without S3 traffic for at least two seconds. Allow up to 15 seconds including the closing snapshot. |
| `quiet_end` and `after_reads` | GET and HEAD both original keys. In traffic mode also GET the independent key written during the outage. |
| `after_reads` and `after_writes` | PUT and GET fresh keys on both payload PGs. |

Snapshots include request counters, process identity, control-plane epochs,
acting sets, durable commands and maintenance work, replica progress and
physical shard hashes. Each snapshot spans multiple read-only observations
with recorded start and end times. A stopped disk remains locally observable.
The initial data PG primary is identified by the node holding the fresh
[shard acknowledgements](../storage/src/cluster/payload_operations.rs).
It can differ between clusters. When that primary stops, its previous
lease can delay activation. `quiet_end.json` preserves the serving samples
and diagnostic errors during this interval.

The return gate requires a newer serving incarnation and epoch, the expected
acting sets, intact shards, matching replica state and no outstanding work
before validation. Later progress cannot rescue a failed quiet interval.
Every snapshot must retain the shard locations, acknowledgements and file
hashes observed when each key first appeared. Each replica's applied index
must advance or hold within an epoch. Only a newer epoch permits an index
reset. The same PG, epoch and index must always yield the same log hash
and state digest, even across replicas.

Each snapshot samples frontend metrics before the control-plane and disk
observations (`metrics_start`) and again after them (`metrics`). A change in
repair or backfill write counters during collection invalidates convergence
even if the durable queue is already empty. The supervisor records these
deltas by phase in `snapshot_maintenance_changes`.

Reads can queue work that remains pending or finishes after writes resume.
The gate checks both samples of the queue depths and the durable repair
and backfill rows. It reports newly pending work in `post_validation_pending`
and completed writes in `post_validation_changes`. Either leaves autonomous
convergence unconfirmed and read assistance unresolved. The observations
end at the final metrics sample.

Only `result.json` from the supervisor can pass the scenario. It includes
the final participant checks and links outage attempts by ID to intervals
in `run.json`. A missing result is incomplete evidence. The Python test
command changes copies of the first pair in memory to check that missed
boundaries and recovery gaps fail. Offline Rust replay checks S3 safety alone.

## Repeat storage outages on one cluster

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-storage-cycles --repeat 3 --data-dir "$out"
python3 -B scripts/_history_cycles_test.py "$out"
cargo run -q -p s3-history -- "$out/history-cycles/history.json"
```

Use `--repeat` from 2 through 16. The same authority, frontend, storage
process group, bucket and history span every cycle. Each cycle stops node 2,
keeps its disk intact, waits quietly during the outage, restarts it and
observes autonomous convergence before validation reads. Odd cycles have
quiet outage traffic; even cycles issue the degraded reads and independent
write. Later cycles GET and HEAD every object retained from earlier cycles.
They also create fresh objects, so the final history covers old and new data
across several process incarnations.

`history-cycles/history.json` and `run.json` contain the complete client
timeline. Each `cycle-N/` has its scenario, stopped-process log and seven
snapshots. The per-cycle `result.json` is diagnostic. Only the aggregate
`history-cycles/result.json` can pass. It derives the complete retained-key
and data-PG set from preceding successful PUTs and committed metadata, then
rejects omitted, extra or duplicate entries in the next scenario. It also
requires one observation for every history attempt in invocation order, with
non-overlapping request intervals, the exact post-validation PUT/GET sequence,
and explicit blockers for unsuccessful writes. Every cycle
gate must pass, with stable retained shard evidence, monotonic replica
progress and storage incarnation across cycle boundaries, exactly the two
recorded setup PUTs between cycles, and live final participants. The
regression script reads the recorded cycle count and mutates saved evidence
in memory to check those boundaries. This scenario uses a short intact-disk
outage. It does not consume a spare or perform node re-admission.

## Replace a storage replica while it stays down

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-spare --data-dir "$out"
python3 -B scripts/_history_spare_test.py "$out"
for mode in quiet traffic; do
    trial="$out/history-1-$mode/trial"
    cat "$trial/result.json"
    cat "$trial/readmission.json"
    cargo run -q -p s3-history -- "$trial/history.json"
done
```

The command runs both trials even if the first fails. It exits nonzero on
any failure, including incomplete historical backfill. Keep both directories.
The Python regressions accept an exercised pair with legal histories and
successful activation, including captures of the [original backfill failure](../../plans/distributed-correctness-testing-plan.md#automatic-replacement-during-a-storage-only-outage).
They change copies of the evidence in memory. Only the saved supervisor
`result.json` gives the original scenario verdict.

Each trial starts a fresh HTTPS frontend, three OpenRaft voters and four
storage processes on one machine. A [debug fixture](../argmin-s3/src/history_spare.rs)
uses the static placement builder with a separate logical host domain per
storage process. This enables the ordinary automatic replacement worker.
The trial covers process loss on loopback. It cannot measure physical host
or network failure isolation.

The supervisor terminates storage 0 between requests and leaves it down
through the saved replacement verdict.
The bucket, object metadata and control payload use PGs 6, 3 and 7, all
on nodes 1, 2 and 3. PG 0 starts on 0, 1 and 2, with node 3 eligible.
The trial checks all eight PGs, including the other four that lose node 0.
In quiet mode the recorder issues no S3 requests from before termination
through `quiet_end`. Traffic mode first runs the same four outage requests
as the return trial. Both modes then wait without S3 probes.

The [observer](../../scripts/_history_spare.py) records local clock status
from each voter, the serving routes and unavailable-map diagnostics in
`transitions.jsonl`. One leader must serve throughout in the same term and
clock generation. No transfer, clock recovery or rejoin is issued. The
four-second lease and 30-second replacement grace fit inside a 120-second
budget starting at the down snapshot. The lease can expire during outage
requests. The supervisor records temporary loss of a serving map in
`transient_observations`. It verifies termination against the pre-fault
placement and checks shard continuity directly on disk throughout peering.
The S3 availability result still depends on the scheduled responses.

The independent PUT starts after `down` and finishes before `outage`.
Its committed placement epoch must be at least the latest observed cluster
epoch before the request and at most the earliest observed epoch afterward.
Peering diagnostics can supply a bound when the serving map is unavailable.
If no route was captured at the write epoch, the gate can use the durable
acknowledgement owner within those bounds because PG 7 keeps the same members.

After two seconds of stable replacement routes the observer attempts a
closing snapshot. It retries while placement is incomplete, replicas
disagree, durable work or queue depth remains, or maintenance counters
advance during collection. It keeps the first clean snapshot or the final
one at the deadline. Each retried snapshot in `transitions.jsonl` retains
its blockers and every replica's applied epoch, index, log hash and state
digest. Replicas may lag each other while catching up. An observed rollback
or conflicting fingerprint at the same PG, epoch and index fails recovery
even if a later snapshot is clean. The `quiet_end` blockers identify the
offending transition by its one-based line number.

Report `activation_ms` from the down snapshot to the first observation of
all PGs serving on the replacement set. `sustained_activation_ms` measures
to the start of the final uninterrupted interval with the closing routes.
It stays null unless that interval lasts at least two seconds.
Check `activated_before_reads`, `historical_payload_placed` and
`converged_before_reads` separately. A serving PG can accept a new PUT
while an old GET still depends on its last two EC 2+1 shards. The gate
checks all three original shard hashes at their new locations. From the
first observation of each PUT it also compares each file's CRC-64/NVME
with its acknowledgement, including parity that GET may never read.
Fresh setup PUTs must use the pre-fault serving epoch; post-validation PUTs
must use an epoch between the surrounding serving-map observations.
Snapshots without file checksums cannot establish redundancy.
The gate ignores retained copies at old locations
when counting restored redundancy. After the closing snapshot, the recorder
validates old data and then writes and reads fresh keys on both PGs. The
same checks for delayed work and read assistance apply as in the return trial.

After `result.json` is final, the supervisor restarts storage 0 with its
original disk and makes no further S3 requests. `readmission.json` reports
whether the new process gained a higher incarnation and a lease under the
same authority while acting-set membership remained unchanged. The lease
deadline must exceed the serving authority's committed timestamp. Every
stopped-node snapshot and replacement transition poll must retain the
original incarnation when its node record is available. A complete serving
map without that record is contradictory. Incarnation and committed time
must not regress during readmission.
Available maps must be complete, have a primary in each acting set and a
single nonregressing placement epoch; maps may be unavailable during peering.
A placement epoch may advance during registration. `readmitted_unplaced`
describes this observed state; it does not claim that the node will be selected
during a later fault. The readmission observation is outside the recorder
history and does not change the replacement verdict. The saved poll
observations contain the authority clock status, any unavailable-map
diagnostic, placement and request counter needed to recompute this
classification. Replay also reads the named stopped-node snapshots and
`transitions.jsonl`. An unavailable pre-restart map leaves
`pre_restart_map_coherent` false and the readmission classification
`unconfirmed`; the earlier replacement verdict remains saved separately.

## Replace a second storage replica after readmission

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-spare-cycles --data-dir "$out"
python3 -B scripts/_history_spare_cycles_test.py "$out"
cargo run -q -p s3-history -- "$out/history-spare-cycles/history.json"
cat "$out/history-spare-cycles/result.json"
```

This trial keeps one cluster, bucket, recorder and S3 history through two
quiet storage outages. The first fault stops storage 0 and replaces it with
storage 3. The supervisor restarts storage 0 with its original disk and
records its readmission before stopping storage 1. The second replacement
must select storage 0, giving PG 0 an acting set of 0, 2 and 3. No S3 request
is sent from either stop through its closing replacement snapshot.

Each cycle writes fresh objects on PGs 0 and 7, validates earlier objects
after the quiet interval, then writes and reads new objects. The aggregate
gate derives retained keys and PGs from successful PUTs, checks request
order and barriers against the one history, and verifies all live shard
files against their original hashes, sizes and acknowledged CRC-64/NVME.
Every retained segment must also keep its original identity on all three
active metadata replicas. The gate compares native SQLite BLOBs with saved
JSON hex identifiers by their canonical segment values. Fresh PUT segment
epochs must fit the surrounding serving-map observations; retained objects
keep their committed historical epochs. The gate binds the second
replacement to the readmitted node 0 incarnation and checks active leases
against committed authority time.
It requires one authority and monotonic committed time and placement epochs
across both cycles and readmission. The closing replacement route must be
observed throughout the final contiguous settling interval; a polling gap
starts a new interval, including a gap caused by slow closing-snapshot
collection. The live observer checks the collected snapshot's timestamp
before accepting it. Surviving process identities must persist through
readmission, the stopped victim must remain down during full retry snapshots,
and maintenance counters must stay stable through the second cycle's opening
snapshot. The readmission snapshot must also have no pending durable work
or recovery queue depth, even if that work clears before the next cycle.
The gate also checks every PG's replica progress across full
observations, pending recovery work, and final participants. Old shard files
outside the current acting set can remain on disk; they do not count as
restored redundancy. Per-cycle and aggregate results are saved even when
evidence is incomplete or convergence fails.

The latest captured two-fault run had 28 successful S3 attempts and a legal
history, with both faults exercised and all retained shard bytes placed.
The live observer closed cycle 1 cleanly after 57.5 seconds.
The second cycle failed the autonomous convergence gate after its
120-second observation budget: a durable PG 0 backfill claim remained on
node 2. Its saved error describes a connection failure to stopped node 1,
which the second replacement had excluded from the acting set. See the
[production recovery handoff](../../plans/multihost-followup-plan.md#repeated-spare-replacement-backfill-claim-2026-12-18).
The regression script uses that capture, clears the claim only in memory
to exercise a passing baseline, and checks that contradictory evidence
fails the gate. It does not alter the saved failing result.

## Transfer authority during storage recovery

```sh
out=$(mktemp -d)
./scripts/uat-s3-tests --smoke history-leadership --data-dir "$out"
python3 -B scripts/_history_leadership_test.py "$out"
for mode in quiet traffic; do
    trial="$out/history-1-$mode/trial"
    cat "$trial/result.json"
    cargo run -q -p s3-history -- "$trial/history.json"
done
```

This pair uses the spare topology and S3 schedule above. Storage 0 stays
down. All three voters stay up. Traffic mode drains the degraded reads
and independent PUT and GET before transfer. Quiet mode sends no S3
requests from before the stop through the closing snapshot. Neither
mode sends S3 probes during the clock fence. `availability` covers only
scheduled attempts. `leadership.end_to_end_ms` includes the whole interval
from draining the initial PUTs through draining validation reads, including
the clock fence and deliberate wait for backfill.

The supervisor waits up to 30 seconds from the down snapshot for node 0's
lease to expire and all PGs to serve with their original acting sets. It
captures the missing redundancy on PG 0, requests a single transfer, then
allows 15 seconds to observe a different leader in a newer term. The gate
requires the three voters to agree on the term, a `RaftLeadershipChanged`
clock fence and a runtime map refusal naming that term. The requested
transfer target and the actual election winner can differ.

Check every election poll, including incomplete voter views. While the
transfer is queued, only the original authority can explain a serving map.
Conflicting leaders in one term or a map served under a fenced clock fail
the trial even if a later poll shows a valid refusal. Compare committed
timestamp high-water marks across serving Raft leaders from the first
snapshot through validation, including the blocked leader and the clock
command reply. Followers can lag during replication.

`transitions.jsonl` retains full snapshots immediately before both admin
commands and at clock confirmation. `interventions.json` records commands,
targets, monotonic times, exit codes and replies. The recorder includes
these in `run.json`. The supervisor checks the clock command against the
observed leader and expects a fresh status confirmation within ten seconds.
The local generation must advance once and the bound term must match.
From the recovery reply through the last validation snapshot, a serving
map requires evidence of that recovered authority. An explicit clock
refusal invalidates `clock_confirmed` even if a later poll succeeds.
The diagnostics CLI labels typed clock failures with
`runtime_map_error=clock_refusal`. This includes committed timestamps
that regress or exceed the allowed forward jump. The supervisor retains
the marker alongside the message and recognizes both timestamp errors
in older captures that contain only the message.
PG peering can temporarily withhold the map while the clock remains healthy.
The 120-second replacement budget starts at that confirmation. If the
replacement was already serving at or before confirmation, the gate fails
and leaves `post_confirmation_activation_ms` null. Otherwise this field
measures to first activation, even if the routes later disappear and return.

Inspect `leadership` in `result.json` for the fence, the confirmed term and
the separate post-confirmation timings. Every surviving lease must advance
beyond the latest pre-transfer deadline. Before S3 validation, the recorder
issues a read-only backfill count on the unchanged PG 7 primary. The current
epoch must succeed and the captured pre-transfer epoch must return
`StaleShardLocation` identifying both epochs. The gate also requires all
the spare trial's checks on historical payloads, pending work and new data.
The regression script can use a pair with incomplete historical backfill.
It simulates the missing copies in memory to ensure a separate defect can
independently fail a passing baseline. The captured result stays unchanged.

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
