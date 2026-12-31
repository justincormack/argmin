<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# S3 workloads

`s3-workload` drives an existing S3 endpoint through the SDK. Use it to replay
a seeded mix of requests against Argmin and compare operation counts, payload
bytes and latency distributions. See the
[workload plan](../plans/production-workload-plan.md). Choose fixed concurrency
to model a bounded client pool or a [phased schedule](#phased-schedules)
to offer arrivals independently of how fast requests complete. Capacity
decisions also require server measurements and representative hardware.

## One run

Use a dedicated, existing test bucket that has never had versioning enabled.
Keep other writers, lifecycle rules and overlapping runs out of the dataset.
Use a trusted endpoint and trusted local files. The client sends signed
requests to the endpoint in the manifest. Use HTTPS outside isolated tests.

Build with `cargo build --release -p s3-tests --bin s3-workload`. Set
`ARGMIN_WORKLOAD_ACCESS_KEY` and `ARGMIN_WORKLOAD_SECRET_KEY` to test credentials
in the environment. For a private CA set `ARGMIN_WORKLOAD_CA` to its PEM path.
The principal needs GetBucketVersioning, ListBucket, GetObject, PutObject
and DeleteObject on the test bucket and objects as appropriate.

Save the dataset settings as `dataset.json`. This example allocates 64 MiB
of logical object data before storage overhead.

```json
{
  "endpoint": "https://localhost:19000",
  "region": "us-east-1",
  "bucket": "workload-test",
  "seed": 42,
  "objects": 1024,
  "object_bytes": 65536
}
```

Save the measurement settings as `run.json`.

```json
{
  "profile": "mixed",
  "concurrency": 8,
  "operations": 10000,
  "max_seconds": 300,
  "verify_every": 10
}
```

```bash
tool=target/release/s3-workload
"$tool" prepare dataset.json manifest.json
"$tool" run manifest.json run.json > mixed.json
"$tool" reset manifest.json
# Change the profile in run.json to read-heavy before the next measurement.
"$tool" run manifest.json run.json > read-heavy.json
"$tool" cleanup manifest.json
```

Run each command only after checking the previous result. Keep the manifest
until cleanup succeeds. Preparation writes a new local manifest exclusively,
claims a random prefix with a conditional ownership marker, fills the slots
and checks the listing. The marker contains the dataset settings. There are
no credentials in the manifest. The prefix changes on each preparation,
while payloads and worker choices depend on the seed.

Before each measurement the client checks the marker, key set and sizes.
Use `reset` to rewrite every slot after a deletion or interruption and before
matched comparisons. This restores logical contents. It can also warm caches
and create reclaim work. Record settling time and initial backlog separately.
After a failed mutation, establish its outcome before reusing the dataset.

Cleanup targets the exact numbered slots, then removes the marker. It leaves
the bucket and unrelated keys alone. Interrupted preparation after the marker
was written can be reset or cleaned up. Interrupted cleanup can be repeated
while the marker exists. If the marker is absent or differs, inspect the
namespace and manifest before further action. The tool refuses to infer
ownership from a prefix listing.

## Fixed concurrency and profiles

| Profile | GET | HEAD | PUT | DELETE | LIST |
| --- | ---: | ---: | ---: | ---: | ---: |
| mixed | 50% | 15% | 20% | 5% | 10% |
| read-heavy | 80% | 10% | 5% | 2% | 3% |
| write-heavy | 10% | 5% | 70% | 10% | 5% |
| churn | 30% | 10% | 30% | 25% | 5% |
| metadata-heavy | 10% | 40% | 5% | 5% | 40% |

These are selection probabilities. Each worker owns a disjoint set of slots,
chooses live keys uniformly and issues one request at a time. PUT fills a
vacant slot first, otherwise it overwrites a live key with the same seeded
bytes. A worker with no live keys issues a PUT. LIST requests the first page
of up to 100 keys across all workers. This slice uses one size, one bucket and
single-request uploads. It cannot distinguish stale generations with identical
contents.

The object count ranges from 1 to 1,000,000 with 1 byte to 16 MiB per object.
There must be at least one object and one operation per worker. Concurrency
ranges from 1 to 256 with at most 256 MiB of configured concurrent payloads.
Include SDK buffers and verification overhead when sizing the client.
Operations are split evenly across workers, up to one billion total.
`max_seconds` ranges from 1 to 86400 and applies only to measurement.
Preparation, reset and cleanup each issue one mutation per slot plus control
requests. Budget these separately.

## Reading the fixed-concurrency report

A run emits one JSON document on stdout. A nonzero exit means a preflight
failure, incomplete measurement or operation error. Preserve any report even
on failure. SDK retries are disabled. A failed mutation stops that worker.
Other workers finish their quotas within the time budget. The SDK timeout
defaults to 30 seconds via `S3_TEST_TIMEOUT_SECS`. Measured requests also have
a 30-second cap and share the remaining run deadline.

- `manifest` and `config` identify the dataset and requested run.
- `elapsed_us` includes worker setup and payload generation. Divide
  `completed` by elapsed seconds for attempted operations per second.
- Each entry in `operations` gives completed and successful counts, error
  counts by code, successful GET or PUT payload bytes and verified reads.
  Every GET is drained and length checked. Each worker compares its first
  GET and every `verify_every` reads thereafter with the seeded bytes. Set
  the interval to 1 for full verification.
- `latency_us` maps inclusive upper bounds in microseconds to counts for all
  outcomes. Sort the keys numerically and accumulate counts to the desired
  rank. The timer covers SDK dispatch through body consumption and comparison.
  It excludes payload generation. Merge counts before computing percentiles.
- `deleted_slots` counts known vacancies at worker exit. It cannot resolve
  ambiguous mutations.

Archive the report with the build revision, topology, client environment and
server metrics. Compare runs with equal starting conditions and sample counts.

## Phased schedules

Use the same `prepare`, `run`, `reset` and `cleanup` commands. Replace the
contents of `run.json` with a schedule. Omit the fixed-mode `operations` and
`profile` fields. For example, offer ten mixed actions per second, step up to
twenty write workflows per second, pause for half a second and check reads.

```json
{
  "concurrency": 4,
  "verify_every": 5,
  "max_seconds": 15,
  "phases": [
    {"name":"base", "duration_ms":2000, "arrivals":20, "workload":{"mix":"mixed"}},
    {"name":"writes", "duration_ms":2000, "arrivals":40, "workload":"put-get"},
    {"name":"drain", "duration_ms":500, "arrivals":0, "workload":"head-get"},
    {"name":"readback", "duration_ms":2000, "arrivals":20, "workload":"head-get"}
  ]
}
```

Each phase specifies an evenly spaced number of **logical actions**. For a
phase of duration D with N arrivals, action i is due at phase start + iD/N,
starting at i = 0. A zero count keeps the phase idle. Repeat phases for
periodic demand or increase counts in successive steps for a staircase ramp.
The schedule allows 1 to 1024 phases, positive integer durations in
milliseconds and 1 to a billion total actions. Set `max_seconds` at least as
long as the sum of the phases, up to 86400 seconds. Leave time for final
in-flight requests to finish. No phase waits for the previous one to drain.

| Workload | Requests per action |
| --- | --- |
| `{"mix":"mixed"}` | One request drawn from the named profile. All five profiles above work. |
| `"put-get"` | PUT a slot, then GET the same key and verify the entire body if the PUT succeeded. |
| `"head-get"` | HEAD a live key, then GET and verify it if HEAD succeeded and the length matched. |

Each workflow keeps its worker until completion, even across a phase boundary.
A failed write retires that worker for the run. No automatic retries or
compensating requests are issued. Seed and arrival number determine the
requested mix. Worker availability, live slots and completion order affect
actual keys, refills and which actions can start. Scheduled requests use the
same bucket, payload sizes, timeouts and concurrency limits as fixed runs.

Optionally set `max_payload_bytes_per_second` to a positive integer at the
top level. The client reserves payload time for the entire action when
admitting it. A PUT-GET reserves two object bodies. A HEAD-GET reserves one.
Headers and listings have no charge. A new payload action arriving before
that interval ends is counted as missed. Reservations carry across phases
and idle time creates no credit. This limits average application payload
admission with up to one action of burst. Actual network traffic can differ
because requests overlap, fail or complete later.

### Recording mutation attempts

For a correctness trial, prepare or reset each prefix immediately before the
run. Append `--record-mutations` to `scripts/collect-workload` or to the
`run` subcommand of `scripts/multihost-workload`. Keep the input schedule
free of `mutation_run`. Each launch saves the manifest or distributed plan
and resolved schedule in `launch.json` before dispatch. Paired local clients
get separate IDs. All generators of one distributed schedule share one ID.
Use a fresh output directory and run ID after interruption. Attempts are
buffered until the report is written, so a lost report leaves a gap.

The logical mutation ID combines a random 128-bit run ID with the zero-based
arrival number across all phases and generators. Missed slots and reads
leave gaps. Each dispatched PUT or DELETE adds a row to `mutations` in
completion order. Use `id` and `attempt` together to identify the attempt.
SDK retries are disabled and the attempt number is always one. Use the
report manifest and local object `index` to find the key. The row includes
the operation, sequence, S3 request ID and error (null for success). A
failed follow-up GET leaves a successful PUT recorded as successful.
The collectors check the partition, request IDs and per-phase outcomes.
They replay the seeded operation for each mutation and track vacant slots
per worker. A mixed arrival switches to PUT when its worker has no live
keys. Every successful PUT-GET or HEAD-GET must have a successful, verified
GET. The verifier counts first-request and follow-up errors separately.
If the deadline expires between requests, the client includes
`deadline_dispatches` in the report. It lists the global sequence, worker
and `skipped_get` flag for every dispatched action, including reads.
The verifier checks the trace against phase counts and mutation slots.
A skipped GET must account for a failed workflow after a successful first
request and must be that worker’s final dispatch. A GET that started and
timed out counts as a GET error. Missing skip evidence fails collection.
A missing response ID, including after a timeout, leaves the attempt
uncorrelated and fails evidence collection.

PUT sets `x-amz-meta-argmin-mutation` to the logical ID. The object bytes
and payload budget stay unchanged. Every GET and HEAD checks this metadata
against the last successful PUT for its key, expecting no marker on seeded
objects. Body sampling still follows `verify_every`. A stale or missing
generation produces `MutationMismatch`. Resetting removes prior markers.

Recording adds header bytes and memory use. Limit each recorded schedule
to 100,000 aggregate arrivals and compare like settings. Default runs omit
these records and metadata. A matching read cannot rule out an intervening
publication or duplicate commit. The [publication audit](../plans/production-workload-plan.md#write-publication-evidence)
is still required for a capacity verdict.

### Reading a schedule report

The client emits a JSON document even when arrivals are missed and returns
a nonzero status for missed or failed actions. Keep stdout in overload tests.
The top level records the manifest, resolved schedule, elapsed time, peak
in-flight actions, retired workers, known deleted slots and phase results.
Each phase has its start offset in milliseconds. Attribute results to the
phase that scheduled the action, including responses completed later.

```text
scheduled = dispatched + missed_late + missed_busy + missed_bandwidth + missed_no_live_key
dispatched = completed
successful actions = completed - failed
```

- `missed_late` counts expired arrival slots. A slot expires at the next
  arrival or the phase end. This includes client wake-up delays and payload
  preparation that took too long. Expired slots are skipped without replay.
- `missed_busy` counts arrivals with no idle worker. The generator keeps no
  waiting queue. Retired workers reduce available concurrency.
- `missed_bandwidth` counts actions denied by the payload budget.
- `missed_no_live_key` counts HEAD-GET actions with no live key among idle
  workers. A subsequent write can refill a vacant slot.
- `completed` includes failed and timed-out actions. `operations` records
  individual SDK requests and errors in the fixed-mode format. A workflow
  can fail after its first request when the run deadline prevents the second.
- `dispatch_delay_us`, `dispatch_to_completion_us` and
  `scheduled_to_completion_us` are action histograms with one sample per
  dispatched action. They measure start delay, service time including any
  follow-up request and total elapsed time from the planned arrival.

Compare all three distributions alongside missed counts. Low service times
can coexist with many unserved arrivals. Client scheduling delay and the
payload limit can constrain the offered load independently of the server.
Use the phase duration to compute offered rate. The completion counts group
actions by scheduled phase and do not measure instantaneous drain rate.

## Collecting a local timeline

Set `sample_ms` on a scheduled run to enable the client timeline. Choose
50 to 60000 ms and at most 10000 intervals over `max_seconds`. Shorter bins
cost memory and produce larger JSON files. Fixed-concurrency runs retain
their summary format. Both modes include `first_byte_us` for successful GETs,
measured to the first nonempty body chunk delivered by the SDK.

Each bin spans a half-open interval of monotonic time starting at measurement
start. The last interval can be partial. Count scheduled and missed actions
at their due times, dispatches at the first SDK call, individual operations
when their responses finish and completed actions when the whole workflow
ends. For example, a PUT-GET can have a PUT in one interval and a GET in the
next. Counts balance across the run. They need not balance within one bin.

[collect-workload](../scripts/collect-workload) runs the client, samples the
loopback server and Linux host twice per client interval, and writes a joined
report. It needs Python 3.11 or newer, procfs and permission to read the
server process statistics. Use a disposable local deployment. Compile the
server with `cargo build -p argmin-s3 --features local-debug-endpoints` and
enable `ARGMIN_LOCAL_DEBUG_ENDPOINT=1` on its loopback listener. The debug
endpoint is for local experiments only. Keep the server PID file current
across restarts. The collector uses the manifest's endpoint and verifies
HTTPS with the same CA as the workload client.

### Auditing standalone publications

Use this diagnostic on one disposable, static, single-node server with no
other traffic and a freshly prepared or reset unversioned prefix per client.
Allow setup operations to settle. Use the loopback configuration above and
the server PID and data directory from the paired experiment below.
Build the audit server and decoder separately so only the decoder needs
storage test hooks. Start this server before preparing the prefixes.

```bash
cargo build -p argmin-s3 --features local-debug-endpoints,test-publication-audit
cargo build -p s3-tests --bin s3-workload
cargo build -p s3-tests --features publication-audit --bin workload-publications
```

The server feature `test-publication-audit` appends the originating
16-character S3 request ID to the random bucket-write reservation ID for
direct and streamed PUTs and current-object DELETEs. The reservation keeps
all 128 random bits. The identifier remains opaque to the storage protocol.
The committed command carries the reservation proof even when another
request helps finish publication. Recovery must never substitute the
helper's trace. The decoder emits only the request ID from this proof.
The feature adds 26 bytes per affected reservation ID and changes the
command bytes and checksums. Keep it off for ordinary performance trials.

```bash
profiles=scripts/fixtures/workload
scripts/collect-workload foreground-manifest.json "$profiles/foreground.json" audit-run \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --interference writer-manifest.json "$profiles/overwrite.json" \
    --audit-publications 2 --revision "$(git rev-parse HEAD)"
```

`--audit-publications` enables [mutation recording](#recording-mutation-attempts)
and takes a minimum post-exit observation time in seconds (1 to 86400). Omit
`--interference` for a single client. Use `--publication-decoder` to select
a different build. Run reclaim probes separately. The reader opens each
metadata database read-only and records the applied index and log hash
before launching clients. It polls on a dedicated thread, waiting 2 ms
between passes, and reads each PG's new rows and applied position in one
SQLite snapshot. The Rust decoder checks canonical command bytes and
recomputes IDs, checksums and chained hashes for comparison with the rows.
The reader checks the initial hash against a retained row or compacted
receipt (zero for an empty log). Each subsequent advance must end at a
decoded row matching the applied hash in that snapshot. A pending slot
at either boundary prevents complete evidence.

Keep the private output directory. `publications.jsonl` contains boundary
positions, advancing PG watermarks and projected command records including
published keys and PUT markers. Raw command bytes travel through a pipe to
the decoder. Offline replay recomputes each V1 log hash from the epoch,
PG, index, previous hash and command checksum. It checks every recorded
watermark against the chain. Only live decoding checks the command
checksum against the original bytes.

Evidence formats 1 through 6 record their version at both boundaries, number the
watermarks in capture order and save the expected count at close. Replay
requires consecutive ordinals, a matching count and a final watermark for
every PG that advanced. The summary reports `format_version` and the
observed `watermarks` count. A null version identifies a legacy archive.
Replay checks any watermarks it contains but cannot establish completeness.

The `publications` section of `timeline.json` counts unique commands by epoch,
PG and index. Repeated observations of one command count once. Two commits
with the same marker count twice. Reclaim and abandonment never count as
publications. The verifier checks all PUT markers against outcomes and
target keys and compares DELETE counts per key. This fixture selects live
keys for DELETE.

Formats 2 through 6 also match each publication to its HTTP attempt. Check the
request ID, operation, bucket, key, PUT marker and commit order per key.
Each successful mutation requires exactly one matching publication.
A `SlowDown` attempt must have none. Other failures remain unresolved,
and any publication by a failed attempt is reported independently.
Missing or ambiguous request IDs fail verification. Older evidence has
no request attribution and can only support the earlier checks.

Formats 3 through 6 include `rejection_reads` in the closing record. After the
minimum tail and any recovery wait, the collector runs `s3-workload observe` for each client that received
a PUT or DELETE `SlowDown`. It checks bucket versioning and prefix ownership
and issues one fresh GET per affected key. Publication recording continues
until those reads finish. These requests run outside the measured phases
and use a separate client with retries disabled. The observer has a
30-second timeout per object and a 120-second limit for each client batch.
It flushes each GET result before starting the next. If the batch stops
early, replay checks the completed reads and reports
`incomplete_rejection_reads` alongside any confirmed corruption.

The publication reader checks the original Linux PID and process start
time after each scan through the final database snapshot. The opening and
closing records include `server_identity`. A missing or changed process
invalidates the audit even if a replacement opens the same SQLite files
and returns the expected object. The closing `server_changed` flag retains
any intermediate change.

The scheduler retires a worker after its first failed mutation. Other
workers cannot touch that key. Replay derives the expected state in
arrival order from the successful mutations on that key.

| Last successful mutation | Required GET result |
| --- | --- |
| None since preparation or reset | Seeded bytes and no mutation marker |
| PUT | Seeded bytes and the last successful PUT's marker |
| DELETE | HTTP 404 with `NoSuchKey` |

The observer checks the full live payload against the deterministic dataset
and records the verified length and marker. Replay checks these observations
against the launch manifest and mutation run ID, requires a distinct GET
request ID for each index, and checks the batch fits between the end of the
tail and the final database snapshot. Raw bodies are not archived.
`publications.rejection_reads` reports expected and verified key counts.
Missing observations, failed reads and state mismatches each fail the
audit. A successful read cannot clear a publication violation or a failed
client exit. Formats through 2 lack this check.

Check `issues` and client exits separately. A history gap can mean a
checkpoint compacted unseen rows. A missing PUT with incomplete history
cannot establish that the server lost a write. A publication carrying a
rejected PUT's marker remains a finding even with gaps elsewhere. A clean
window covers only the observed interval. The scheduled client still
disables retries. This check cannot exclude later recovery or certify
capacity. Polling and decoding add load, so record these settings with
the run.

### Checking standalone publication recovery

The debug collector records format 4. To record format 6 on a standalone
Linux release server, build the server and tools separately.

```bash
cargo build --locked --release -p argmin-s3 --features test-publication-audit
cargo build --locked --release -p s3-tests --features publication-audit \
    --bin workload-publications --bin s3-workload
```

Start the server with [private metrics](configuration.md#private-frontend-metrics)
at `ARGMIN_DIAGNOSTICS_SOCKET_PATH="$runtime/metrics.sock"` and debug HTTP
disabled. Use a private 0700 runtime directory. Prepare the datasets as
above and run the collector as the server user.

```bash
profiles=scripts/fixtures/workload
scripts/collect-workload foreground-manifest.json "$profiles/foreground.json" audit-run \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --interference writer-manifest.json "$profiles/overwrite.json" \
    --frontend-metrics-socket "$runtime/metrics.sock" --client target/release/s3-workload \
    --publication-decoder target/release/workload-publications \
    --audit-publications 2 --revision "$(git rev-parse HEAD)"
python3 -B scripts/_workload_publications.py audit-run
```

Replay checks publication correctness separately from client exits and
timeline issues. It compares the recomputed summary with the saved one.
Early format 4 captures that excluded the delay before the first probe
can report `publication_summary_mismatch` even when the verdict agrees.

For ordinary release sampling omit the server audit feature, decoder and
`--audit-publications`. Both socket modes verify ownership of the loopback
listener and metadata files, check SQLite state at setup and record the 16
frontend gauges. Each read opens a fresh connection, checks peer credentials
and verifies the socket and server process identity. There is no HTTP
fallback. Worker progress, reclaim depth, admission events and storage RPC
measurements remain unavailable. Use debug collection for worker experiments.

Keep the fixture exclusive, including all other prefixes on
the server. The recovery probe covers every PG. It checks these conditions
at preflight and again after the minimum tail.

- No pending metadata command, bucket write reservation, object generation
  reservation or unfinished stream in any metadata database.
- No active or waiting HTTP requests in any method class and no requests
  in flight.
- Zero metadata command recovery flights across the frontend pool.
  The gauge `metadata_command_recovery_flights_max` reports the
  maximum registry size because frontends can share a registry.

When that maximum is positive, the debug probe also saves optional
`metadata_command_recovery_sample_*` gauges in `runtime`. They describe
one arbitrary entry from a registry with that maximum. Match its current
command's `cluster_epoch`, `pg_id` and `log_index` against the trace. Check
`in_progress`, `awaiting_authorized_recovery` and `handoff_requested` for
its state. Samples may change between probes and never affect the idle test.

After the tail, `--recovery-timeout SECONDS` allows 1 to 86400 additional
seconds for these conditions to hold. The default is 30. Both collection
and replay measure that budget from the recorded last client exit plus
the minimum tail. The collector wakes at tail expiry even between sampling
ticks. Delays before the first probe count against the budget.

The log reader continues independently during this wait. An unsuccessful
pass is retried after up to 50 ms. Format 6 writes every attempt, including
empty 503 responses, to `recovery.jsonl` as it completes. Replay checks
consecutive ordinals starting at one against the closing `recovery.attempts`
count. Both paths process one record at a time. Allow disk space for long
waits. At 16 PGs, a day of busy probes can produce about 6 GB of JSON.
Format 5 kept these attempts inline.

Periodic samples in format 6 carry the observed client exit time once
the minimum tail begins. Replay checks the exit time against the closing
record, rejects active clients during the tail and requires the final
periodic scrape to finish before the recovery wait starts. The ordering
checks also apply to format 5 using its recorded scrape and client data.

Each socket read has a two-second limit, capped by the remaining budget
during the wait. Format 4 retains the first
unsuccessful pass, if retried, and the last pass. Replay requires a
complete first pass showing activity or a database change, or an explicit
`probe_failed` record. Timestamps alone cannot establish why the collector
waited. A second check follows the verification GETs even on timeout.

Each pass brackets the PG queries and runtime scrape with SQLite
`PRAGMA data_version` on each connection. A changed counter invalidates
that pass. The last pass and confirmation must also agree with each other
on the same connections and match every PG's epoch, applied index and
hash at the closing watermark. This can conservatively reject a run if
unrelated maintenance writes metadata during verification.

See `publications.recovery` for the status, attempts and elapsed wait in
microseconds. A timeout, missing evidence or unconfirmed state fails the
audit. Earlier formats have no recovery verdict. An idle observation
covers the standalone publication path in this fixture. It does not
establish that reclaim or all background work has drained, or exclude
new work arriving later.

### Forcing a direct PUT recovery handoff

Use a disposable loopback server only. Build the server separately with
`cargo build -p argmin-s3 --features local-debug-endpoints,test-publication-handoff`.
This includes request correlation. Prepare one 8192-byte object as above
with the fault disarmed. Stop the server, keeping the data directory.
Derive the exact target from the prepared manifest.

```bash
key=$(python3 -c 'import json; print(json.load(open("manifest.json"))["namespace"] + "/objects/00000000")')
export ARGMIN_TEST_PUBLICATION_HANDOFF="workload-test/$key"
```

Restart that binary on the same endpoint with the same storage, redirect
stderr to a fresh private `server.log` and update the PID file. Unset the
variable in the parent shell. The first matching fresh direct PUT with a
bound request ID and foreground recovery leadership injects an unconfirmed
outcome before apply and expires its work budget. This forces the normal
handoff path. Recovery may finish before the original request returns.
Use a new process for each trial. A different key serves as a control.

Save this schedule as `handoff.json`.

```json
{
  "concurrency": 1, "verify_every": 1, "sample_ms": 250, "max_seconds": 30,
  "phases": [{"name": "handoff", "duration_ms": 2000, "arrivals": 1, "workload": "put-get"}]
}
```

```bash
scripts/collect-workload manifest.json handoff.json handoff-run \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --audit-publications 2 --revision "$(git rev-parse HEAD)"
```

Preserve the collector exit status. Even if the PUT returned
`InternalError`, check the object after collection. Use the AWS CLI with
the local test credentials, region and CA, pointing it at the same
loopback endpoint. Keep the evidence private.

```bash
aws --endpoint-url https://localhost:19000 s3api get-object \
    --bucket workload-test --key "$key" body.bin --output json > get.json
grep '^publication-handoff ' server.log > events.txt
scripts/check-workload-handoff handoff-run events.txt get.json body.bin
```

The collector records each client's mutation run ID in the `mutation_runs`
field of `timeline.json`. Handoff replay rejects timelines with missing
or mismatched IDs, including older captures without this field.
The replay requires a foreground relinquishment and an authorized apply
matching the durable command by request ID, epoch, PG, index and checksum.
It also compares the independently fetched mutation marker and every
payload byte. The control should emit neither event and fail this handoff
check. A zero replay exit confirms the evidence only. A recovered PUT
that returned `InternalError` still fails the workload with
`failed_put_published` and `unresolved_put`. Never count that outcome
as a capacity rejection or assume it is safe to retry.

#### Holding recovery through the release audit

Use the [standalone release setup](#checking-standalone-publication-recovery)
with `--features test-publication-handoff` on the server. This feature
includes the audit binding. Keep debug HTTP disabled. Prepare the single
object and target the exact key as above. On restart set
`ARGMIN_TEST_PUBLICATION_HOLD=1` alongside `ARGMIN_TEST_PUBLICATION_HANDOFF`
and use `ARGMIN_MAX_INFLIGHT_REQUESTS=1`. Only the first authorized recovery
of that request pauses for six seconds before apply. The timer starts on
the server, independently of the collector. Omit the hold variable for an
ordinary forced handoff control.

Run the same two-second schedule with the private socket. Preserve the
nonzero status and fetch the object and events as above.

```bash
scripts/collect-workload manifest.json handoff.json handoff-run \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --frontend-metrics-socket "$runtime/metrics.sock" --client target/release/s3-workload \
    --publication-decoder target/release/workload-publications \
    --audit-publications 2 --revision "$(git rev-parse HEAD)"
# After saving events.txt, get.json and body.bin
scripts/check-workload-handoff --hold flight handoff-run events.txt get.json body.bin
```

This check requires an InternalError, the matching held event and a stable
post-tail observation with one recovery flight and no HTTP occupancy.
The target PG must still be pending at the exact epoch, index and hash
preceding the eventual PUT. Across stable probes the target PG must stay
in the same epoch, its applied index cannot decrease and repeated indices
must have the same hash. Replay also requires confirmed idle and the
original publication violations. A run that misses the observation cannot
establish late application.

For the queued HEAD control prepare a separate 8 MiB object named
`blocker` in the same bucket before starting the audit. Start the following
in a second shell just before collection, with a fresh output directory
and no existing `get.headers`. Use the local UAT credentials, CA and
loopback endpoint. The throttled GET should receive HTTP 200 and hit
curl's four-second limit (exit 28). The HEAD should succeed once the GET
disconnects. Save the headers and HEAD response.

```bash
deadline=$((SECONDS + 30))
while [[ ! -s handoff-run/recovery.jsonl ]]; do
    (( SECONDS < deadline )) || exit 1
    sleep 0.05
done
printf 'user = "%s:%s"\n' "$ARGMIN_ACCESS_KEY_ID" "$ARGMIN_SECRET_ACCESS_KEY" |
    curl --config - --cacert "$ca_path" --aws-sigv4 aws:amz:us-east-1:s3 \
        --limit-rate 1024 --max-time 4 --fail --silent --output /dev/null \
        --dump-header get.headers "$endpoint/workload-test/blocker" &
reader=$!
while [[ ! -s get.headers ]]; do kill -0 "$reader" || exit 1; sleep 0.05; done
aws --endpoint-url "$endpoint" s3api head-object --bucket workload-test \
    --key blocker > head.json
status=0
wait "$reader" || status=$?
test "$status" -eq 28 && grep -q '^HTTP/1.1 200' get.headers
```

Use `--hold queue` in place of `--hold flight` on this fresh run. In
addition to the isolated flight, replay requires a HEAD waiting behind an
active GET while the PUT is pending and again after the flight clears,
with all durable positions final and recovery roots clear. The gauges
show occupancy at the probe times. They cannot identify individual HTTP
requests or prove uninterrupted queue occupancy between observations.

### Paired reclaim experiment

Use the credentials and dedicated unversioned bucket described above.
Build the client with `cargo build -p s3-tests --bin s3-workload` or supply
`--client` explicitly. Set `SERVER_PID_FILE` to a file containing the server
PID and `DATA_DIR` to the server data directory. Use the earlier dataset
example with 32 objects of 8192 bytes each for the small smoke run.
Prepare two fresh prefixes on the same server. Preserve their manifests.

```bash
tool=target/debug/s3-workload
profiles=scripts/fixtures/workload
"$tool" prepare dataset.json foreground-manifest.json
"$tool" prepare dataset.json writer-manifest.json

"$tool" reset foreground-manifest.json
"$tool" reset writer-manifest.json
sleep 1
scripts/collect-workload foreground-manifest.json "$profiles/foreground.json" control \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --revision "$(git rev-parse HEAD)"

"$tool" reset foreground-manifest.json
"$tool" reset writer-manifest.json
sleep 1
scripts/collect-workload foreground-manifest.json "$profiles/foreground.json" reclaim \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --revision "$(git rev-parse HEAD)" \
    --interference writer-manifest.json "$profiles/overwrite.json"
```

Check each result before proceeding. Use new output directories. Save the
actual revision used to build the binaries, including any local changes.
Confirm comparable starting queue depths in the samples. The one-second
pause alone cannot guarantee a clean baseline. Both clients launch together
and preflight independently. Their measured start offsets appear in the
report. Disjoint measurement windows, including windows that only touch
at an endpoint, produce a `missing_interference_overlap` issue and a nonzero
collector exit. For partially overlapping windows, check which phases actually
overlapped the extra traffic. The second client overwrites its own keys to create reclaim work.
Its foreground traffic also consumes resources. This comparison measures
the combined interference and cannot isolate the cost of reclaim alone.

The [foreground schedule](../scripts/fixtures/workload/foreground.json)
offers 5, 15, 30, 100 and 5 mixed actions per second. The
[overwrite schedule](../scripts/fixtures/workload/overwrite.json) offers
80 PUT-GET workflows per second for 7.6 seconds, finishing just before
the four-second recovery phase. These are smoke settings. Calibrate the
rates and extend the steps on the target hardware for a capacity study.

The collector exits nonzero for client errors, missed actions or collection
issues. Retain the artifacts even on overload. Check `failed` separately from
`missed`. Resolve uncertain mutations before resetting or cleaning up. After
reviewing both trials, clean up each manifest with the original client.

```bash
"$tool" cleanup foreground-manifest.json
"$tool" cleanup writer-manifest.json
```

### Reading the evidence

- `summary.txt` pairs action counts and p99 latency with peak and last
  observed outstanding reclaim work per phase. `NA` means no observation.
  Check the number of samples before interpreting tail latency.
- `foreground.json` and optional `interference.json` hold the original client
  reports. `raw.jsonl` preserves each sample as it arrives. `timeline.json`
  includes the joined intervals, samples, client exit codes, binary hashes,
  host description, histogram summaries and quality flags. Interference bin
  indices identify overlaps in the second report. Never sum overlapping
  bins twice or split their histogram counts proportionally.
- Start and end Unix timestamps bridge processes on the same host. Bracketing
  gives clock uncertainty in microseconds. Samples use the midpoint of the
  collection interval. Clock drift or a wall clock step above 5 ms flags
  unreliable alignment. A sample can straddle a phase boundary.
- `metrics` retains selected server gauges, worker admissions by class and
  reclaim events summed over PGs. `delta` contains differences for counters
  present at both adjacent samples. Changes in PID or process start time,
  decreasing counters, missed scrapes, long gaps and slow samples interrupt
  comparisons. Missing series remain absent. A short trailing bin can end
  before another sample is due. Consult `issues` before using the result.
- `host` records available memory, free space, system CPU ticks, combined
  network bytes across interfaces and block device counters when available.
  `host_delta` includes process CPU tick differences for stable identities.
  Divide by ticks per second and elapsed seconds for cores used. Disk
  service times are cumulative milliseconds and sectors are 512-byte units.
  Host network and disk activity includes unrelated processes. Sampling
  also consumes resources. Keep its cadence fixed across trials.
- `observed_completion_delta`, `observed_reclaim_error_delta` and
  `observed_pg_capacity_deferred_delta` sum comparable increases in reclaim
  counters. Both adjacent samples must fall in the foreground window, including
  its start and excluding its end. Missing series or no usable pair produce
  `null`. Events before the first observation of a counter are unmeasured.
  Errors count attempts and can include retryable metadata conflicts.
  Capacity deferrals count enqueue attempts. Several can refer to the same
  durable root.
- `final_outstanding` uses the last foreground-window
  sample no more than one bin old. A later zero from an interference client
  that ran longer cannot erase remaining work. Check outstanding depth
  after traffic falls. A sampled zero does not prove that every durable
  record has drained. A root deferred at the PG cap can remain in metadata
  until a later durable scan. See the [diagnostic replay](../plans/production-workload-plan.md#reclaim-diagnostic-replay).
  The collector lists unavailable measurements including
  connection pool waits and oldest eligible reclaim age. See the
  [feedback guide](feedback-loops.md) for gauge scope and freshness.

### Reading admission timing

Use `timeline.json` → `admission` for the period between the first and
last complete scrapes inside the foreground measurement window. Offsets
are in microseconds relative to the foreground start. The timeline retains
each sample with its uncertainty and the limit in effect. A gap, unreliable
clock, missing series or changed limit makes the affected results
inconclusive. Check `issue` before using any class. The text summary shows
events with nonzero counts. Earlier servers lack these measurements.

- `http` groups by GET, HEAD, PUT, DELETE, POST, OPTIONS and OTHER. All
  methods share the listener's `limit` and `budget_us`. Admission happens
  before operation selection. Both workload clients and their retries
  contribute, while local debug requests bypass the semaphore.
  `admitted_elapsed_us` includes successful waits below the 10 ms pressure
  threshold. `timed_out`, `closed` and `cancelled` distinguish budget
  exhaustion, a closed semaphore and cancellation while waiting.
  Their elapsed times end at the decision or cancellation. Later S3 errors
  and transport delivery time are outside that measurement.
- `background` groups by [maintenance class](feedback-loops.md#maintenance-admission).
  Each permit check succeeds or returns a denial reason immediately.
  Decision times include the policy check. A worker can wait for a later
  retry outside the check. `limit` sums the class limits of live admission
  domains in this process. Each domain enforces its own limit independently.
- Divide each `*_elapsed_us` total by its matching nonzero event count for
  the mean in microseconds. For example, divide `finished_elapsed_us` by
  `finished` for mean permit lifetime. HTTP retains the permit until the
  last owner releases it, including response streaming. A finish can release
  a permit acquired before the window. Counts can differ at the boundaries.
  Sampled peaks can miss short bursts. The classes are sampled separately,
  so their peaks need not coincide.

### Storage RPC admission

Run the paired schedules against a loopback frontend with separate storage
processes and local debug endpoints enabled. A standalone server using only
in-process storage has no RPC pools. The collector reports that case as
unavailable. To exercise the feedback loop, change the frontend's configured
storage RPC admission limit between fresh runs. Keep the client schedules
fixed and set the HTTP limit at or below the smallest RPC limit in the
comparison. A remote frontend caps HTTP concurrency at its RPC limit.
Check `admission.http.get.limit` for the effective value. Use the [configuration guide](configuration.md) for
the deployment and the [feedback guide](feedback-loops.md#storage-request-admission)
for the effective limits.

Inspect `storage_rpc.pools` in `timeline.json` and the `storage_rpc` rows in
`summary.txt`. They use the same complete samples as HTTP admission.
Process-local pool IDs distinguish independent clients for the same node.
The debug endpoint reads `storage_rpc_pool_registration_total` and the live
pool list under the same registry lock. Each new pool advances the counter
even if it disappears before the next scrape. The collector requires a
constant counter throughout the window, including windows with no live
pools. Older pool captures without this counter cannot establish continuity.
The endpoint snapshots each pool under its own admission lock.
Different pools can be sampled at slightly different times within the scrape.

- `admitted` counts permits granted. `waited` counts successful admissions
  that had to wait for capacity. `admission_us` sums acquisition time across
  **all** successes, including uncontended checks. Divide by `admitted` for
  the mean. `hold_us` sums the lifetimes of the `finished` permits through
  release. A permit may cover a session with multiple messages.
- `timeouts` and `timeout_us` cover failed acquisition attempts. The JSON
  breaks them down by the first constraint that forced a wait, including
  total, shared, class and pending-envelope limits. `timeout_deadline`
  means the deadline expired without an observed capacity block.
  `budget_us` is the configured class budget. An operation can impose an
  earlier deadline. Storage timeouts and S3 response codes are separate
  observations.
- `min_limit` and `max_limit` are sampled class caps. Start-write capacity
  responds to active completion and progress work. Shared and total limits
  still apply. Existing writes can outlive a cap reduction. All other classes
  must fit their limits. Pending envelopes must fit both their own limit and
  the active completion count. Class totals combine foreground and worker callers.
- `broad_lease` and `shard_lease` measure client session permits for broad
  snapshots and specific shard locations. Both use shared capacity. Each
  limit applies to the **combined** active lease count when admitting that
  kind. A shard lease can take the combined count above the broad threshold.
  The verifier checks that both active counts sum to `lease_active`. Count
  them once when calculating occupancy. Older pool captures without both
  class series are incomplete under this verifier.
- Lease `timeout_class_limit` means the combined lease count first blocked
  admission. Pool and shared limits take precedence when several gates
  bind. Admission ends before opening the session. A granted permit can
  still encounter a failed connection or a refused lease on the node.
  Hold time runs until the client drops the permit.
- A pool replacement, missing series, counter reset, changing configuration
  or inconsistent active count invalidates the window. Use the raw series
  to inspect transitions. A peak of zero sampled waiters can coexist with
  successful waits between samples.

### Metadata command sessions

Read `storage_rpc.pools[].metadata_session` or the `metadata_session`
rows of `summary.txt` for explicit client PG critical sections. These
sessions use completion permits. Adding them to the RPC class totals would
double count their work.

| Stage | Client interval |
| --- | --- |
| `permit` | Start opening the session through completion permit acquisition |
| `connect` | Set up the session stream |
| `pg_lock` | Construct the session, encode the request and await the PG lock reply |
| `held` | Successful reply through client shutdown of the stream on drop |

Each stage reports entries, successful completions, their cumulative
`elapsed_us`, peak sampled activity, failures by outcome and cumulative
`failed_us`. Divide successful time by completions in that stage. A session
already running at the first sample can finish inside the window. Its
entire elapsed time then counts. The verifier reconciles entries against
completions, failures and active work at each sample. Between consecutive
samples, successful time can increase only with a completion and failed
time only with a failure in that stage. A successful stage enters the next
under the same lock. From connection setup through shutdown
each session occupies a completion permit distinct from pending envelopes.
Older captures missing the stage series are incomplete for this analysis.

`capacity` includes exhaustion of the permit deadline or a resource rejection
in the PG reply. `node_deadline` requires a decoded deadline reply.
`transport_timeout` covers local expiry before PG lock dispatch as well
as transport timeouts while waiting for a response. Remaining errors
appear under `other_error`.
A successful session opening says nothing about later mutations.

The lock round trip includes transport and dispatch. A storage-side
`metadata_command_session_wait` trace event measures a successful acquisition
that encountered contention. It also covers individual commands taking the
PG lock outside a session. Never subtract this aggregate from client time.
The held interval ends locally and cannot establish when the node released
its guard.

### Storage PG lock waits

Inspect the storage role in `traces.json` after running
`scripts/multihost-workload traces`. The [PG queue](../crates/storage/src/storage_node_server/admission.rs)
records one `metadata_command_session_wait` on acquisition after contention.
A deadline exit emits `metadata_command_session_timeout`, including expiry
before queueing. Repeated blocked-holder diagnostics count separately.

Under `pg_lock.wait` and `pg_lock.timeout` the collector groups each event
twice. Use one grouping at a time.

- `by_rpc` identifies the requester by decimal
  [storage wire code](../crates/storage/src/storage_rpc/types.rs).
  Code 121 opens an explicit PG session, 22 reads a pending envelope
  and 27 checks abandonment. Code 0 means missing RPC context.
- `by_initial_holder` identifies the operation that acquired the lock held
  when the ticket first encountered contention. A session can run several
  commands under that lock. The holder can change while the ticket waits.
  `none` means no holder was observed, including when earlier tickets
  still had priority. Code 0 means a holder existed without a known RPC
  kind. This grouping cannot assign the entire delay to that holder.
- `count`, `wait_us` and `max_wait_us` count outcomes and measure total
  and maximum acquisition or rejection time from the start of the lock
  attempt. `max_ahead` is the largest initial number of earlier tickets
  plus the holder if present. `sleeps` sums condition variable waits,
  including repeated sleeps after wakeups. PGs share a condition variable.

Each event belongs to the window in which it was emitted. A missing group
means no such event was observed. Legacy traces provide only aggregate
successful wait times. Malformed lock fields or mixed legacy and attributed
waits invalidate the affected window. Trace span cannot establish that
every event was written. Keep raw traces private.

For a local run with one dedicated storage process on the same host,
set `run` to the collector output directory and `trace` to the matching
storage trace. Use a fresh trace per process and bracket the window with
storage activity, for example by writing a separate probe object after
the collector exits.

```bash
PYTHONPATH=scripts python3 -B - "$run/timeline.json" "$trace" <<'PY'
import json, sys
from _workload_remote import trace_counts

with open(sys.argv[1]) as source:
    timeline = json.load(source)
if timeline["issues"]:
    raise SystemExit(timeline["issues"])
admission = timeline["admission"]
rows = [r for r in timeline["samples"]
        if admission["first_offset_us"] <= r["offset_us"] <= admission["last_offset_us"]]
window = dict(begin=rows[0]["unix_us"], end=rows[-1]["unix_us"])
with open(sys.argv[2], "rb") as source:
    counts, = trace_counts(source, [window])
if counts is None:
    raise SystemExit("incomplete storage trace")
print(json.dumps(dict(window=window, trace=counts), indent=2))
PY
```

Run `python3 -B -m unittest discover -s scripts -p '_workload*test.py'` to
check the offline analysis.

## Verifying interference

These are harness checks. Use fresh output directories and keep the exit status
alongside each report. A background task can finish successfully while clients
see throttling. Compare identical schedules, data populations, sampling costs
and builds before attributing a change in latency to the worker.

### Reclaim and checkpoint pressure

Use two fresh manifests as in the paired experiment. Use a dedicated standalone
server with one local node, a static contiguous set of PGs starting at zero and
no other writers. Allow the initial metadata checkpoints to settle. Each PG
must have an initial checkpoint, so populate more objects if some PGs remain
unused. Run the same read schedule without the writer for a traffic control.

```bash
profiles=scripts/fixtures/workload
scripts/collect-workload foreground-manifest.json "$profiles/read-through-drain.json" idle \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --control-writer writer-manifest.json --revision "$(git rev-parse HEAD)"

scripts/collect-workload foreground-manifest.json "$profiles/read-through-drain.json" debt \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" \
    --interference writer-manifest.json "$profiles/overwrite.json" \
    --verify-overwrites 120 --revision "$(git rev-parse HEAD)"
```

The idle control uses the same database probes and rejects observed debt.
For a lower arrival rate use `paced-overwrite.json` in place of
`overwrite.json`. It offers 25 workflows per second for 24 seconds and
continues into the low-read phase. The original burst offers 80 per second
for 7.6 seconds. Check writer admissions before comparing results.
The first phase sends HEAD-GET workflows during PUT-GET overwrites. The next
phase keeps low-rate reads running for 125 seconds. The collector checks the
server's open metadata files via procfs and uses SQLite read-only connections.
Each PG query reads one snapshot and releases it before the next PG. Sampling
adds IO and does not give an atomic cross-PG snapshot. Restrict this mode to
local diagnostics. It depends on the current schema and checkpoint cadence.

- Inspect `pgs` on each sample for the writer's durable single-part reclaim
  rows and each PG's applied and checkpoint indices. The latter cover all
  namespaces. A distance of 64 commands qualifies a PG for routine recording.
  An earlier frame-size trigger is outside this measure.
- `overwrite_debt.peak_during_overlap` requires observed roots and due PGs
  while both clients are measuring. `progress` counts per-PG net decreases
  between samples and advances for previously due checkpoints. New arrivals
  can mask decreases. A PG can qualify more than once.
- The deadline starts when the collector observes writer exit. Two consecutive
  post-exit observations must show zero writer roots, zero outstanding
  reclaim and no PG due by distance. `confirmed_clear_us_after_exit` includes
  sampling delay. A missing observation, discontinuity, absent pressure or
  unconfirmed drain invalidates the experiment. `remaining` is the last
  observed residual through the deadline. Unknown is reported as null.
  Late samples remain in the timeline and cannot turn a timeout into success.
  Review missed arrivals and retry counters even if the durable work cleared.

#### Replaying discovery after the queue empties

For capacity deferrals use the ordinary `--verify-overwrites 120` run above.
When a slot opens in a PG that turned away work, the scanner can bring
the next pass forward to one second after it observes the request.
`reclaim_scan_capacity_rescheduled_total` counts shortened deadlines.
Several PGs can share one pass. A request during a scan waits until the
pass ends. An earlier deadline, including an existing retry, stays in place.
Check the counter alongside `reclaim_scan_due_in_us`, PG visits, worker
completions and durable rows. Admission can still delay the scan.

When a PG has turned away work or admitted a root from discovery, its
last successful worker can look up one more durable root in that PG.
This uses the same maintenance permit, normal queue limits and active
root exclusions. An admitted successor goes to the back of the work
queue. This lookup does not count as a scanner pass. A blocked root or
failed lookup still relies on periodic discovery.

For [admission comparisons](../plans/production-workload-plan.md#reclaim-fairness-for-shared-admission),
match completed overwrites per second as well as the offered schedule.
Record durable rows at writer exit and keep the processes alive to
measure time to drain. A zero in-memory depth alone cannot end the run.

To check periodic discovery specifically, add `--verify-safety-scan` to
the `--verify-overwrites 120` command above. Early drain from capacity
rescheduling cannot verify periodic discovery.
Use this for a dedicated reproduction with one scanner and a fresh process.
Keep the reader running across the ordinary 60-second safety interval and
allow time for follow-up passes. A run with no residual at zero depth
cannot demonstrate this case, even if every workflow succeeds.

Inspect `overwrite_debt.safety_scan` and the matching samples in
`timeline.json`. Times ending in `mono_us` use the collector's monotonic
clock. The collector needs a post-writer observation with durable rows and
zero outstanding, followed by an idle HTTP baseline with no outstanding
work, active object attempts or scan in progress. The baseline uses the
preceding SQLite row count and requires unchanged worker completions
between scrapes. Each HTTP scrape precedes its SQLite reads. If those reads
show zero rows before the scrape shows a scan start, the collector checks
the following scrape for a start. Missing confirmation leaves the pass
unverified.

A new periodic scan must start and finish. Each completed pass must account
for at least as many PG visits as there are metadata databases. The scan
delta covers the baseline through the first observation of the finish.
Any increase in `reclaim_scan_inspection_error_total` over that interval
invalidates coverage, even if a subsequent retry drains the rows. The
counter covers payload and both bucket deletion checks. Older captures
without this counter cannot certify coverage. The collector also compares
worker completions from the baseline through confirmed drain with the
baseline row count. A sample gap, scanner restart, unexplained difference
or absent pass invalidates the verification. The ordinary drain and pressure
checks still apply.

- `reclaim_scan_*` covers shared discovery for payload reclaim and bucket
  deletion. PG visits include empty PGs. A completed pass may require a
  retry after finding a row or encountering an error. Startup, route refresh,
  capacity rescheduling and retry passes earn no new safety starts. `next_pg` is the
  resume cursor when present. `due_in_us` measures scheduled delay and
  `progress_age_us` measures time since a batch advanced through a PG.
  `busy_us_total` sums batch elapsed time, excluding delays between batches.
- `reclaim_discovery_*` sums the per-PG object scan outcomes. The scanner
  examines at most one payload root per PG per pass. A queued root can still
  wait behind other work. Missing event series remain absent.
- `reclaim_worker_*` covers object execution only. Inspect active attempts,
  cumulative attempt time across workers, last completion age, completions,
  missing roots, deferrals, authorization recovery retries, other retries
  and failures. PG cooldown deferrals skip execution. Counts describe events
  and attempts, so two capacity deferrals can refer to the same root.
- Each PG's `oldest_created_ms` gives the oldest writer row's creation time
  in Unix milliseconds or null for an empty PG. A lease may delay eligibility.
  Aggregate agreement cannot identify individual generations or prove that
  a particular retry completed.

### Physical shard audit

Populate a separate manifest with at least 2048 objects for a 16-PG smoke.
Keep that population stable during measurement. For an accelerated run, set
`ARGMIN_SHARD_SCAVENGER_SWEEP_INTERVAL_MS=1000` **on the server** before
startup. Record the override with the artifacts. Use a longer read schedule
for the ordinary 30-minute cadence or larger inventories.

```bash
scripts/collect-workload foreground-manifest.json scripts/fixtures/workload/sustained-read.json audit \
    --server-pid-file "$SERVER_PID_FILE" --data-dir "$DATA_DIR" --verify-audit 100
```

Two pass completions bracket at least one whole traversal during reads. The
collector rejects incomplete scans and requires at least 100 file visits per
successful physical PG scan on average across the window. Repeated visits
count each time. `audit` reports traversals, PG scans and file visits, including
partial traversals at the window boundaries. This checks periodic scan
completion. It makes no claim about repairing damage found in the pass.
Combine with `--verify-overwrites` to measure concurrent pressure.

### Accelerated logical cleanup

```bash
for scenario in expire abort delete; do
    target/debug/s3-workload local-scenario "$scenario" 8 \
        scripts/fixtures/workload/local-read.json >"$scenario.json" || break
done
```

Each command starts its own temporary HTTP test server and creates 32 seeded
foreground objects. It accepts 1 to 256 cleanup items. It never uses a supplied
endpoint or changes rules on an existing bucket. For expiration and abort
it installs one-day lifecycle rules and creates objects or incomplete uploads
with a part each. The test clock advances only for explicit lifecycle sweeps
three days ahead. For deletion it puts and removes an object in each target
bucket and checks that the bucket is empty before requesting deletion.

The command verifies the starting inventory and schedules cleanup on an
independent task 100 ms into the run. It polls S3 listings through a 30-second
deadline. `remaining_by_elapsed_us` pairs elapsed microseconds with the
visible item count. `trigger_us` and `cleanup_finished_us` bracket cleanup.
`overlapping_requests` counts individual SDK requests whose execution
intersects that window, including requests already in flight at the trigger.
Idle phases, missed arrivals and requests that only touch a window boundary
do not count. Zero overlap, a cleanup error or a failed client makes the
command fail. These results establish logical disappearance.
Physical reclaim, finalizer completion and production timer behaviour need
separate evidence.

### Repair, movement and restart

Run a single focused smoke per disposable cluster. Leave debug endpoint
configuration to the UAT script. Use Bash 5 and Python 3. The script uses
its ordinary test credentials and creates a private output directory.

```bash
scripts/uat-s3-tests --smoke shard-repair --workload-dir repair
scripts/uat-s3-tests --smoke pg-backfill-migration --workload-dir backfill
scripts/uat-s3-tests --smoke metadata-pg-migration --workload-dir migration
scripts/uat-s3-tests --smoke route-change --workload-dir route
scripts/uat-s3-tests --smoke route-change-control-plane-restart --workload-dir restart
```

The script runs 30 seconds of HEAD-GET traffic in a fresh bucket. The
single-iteration movement fixtures target PG 0. The foreground bucket,
ownership marker and object metadata stay off that PG. Payloads may use it.
The ordinary smoke checks still apply.

| Scenario | Trigger | Progress and terminal checks |
| --- | --- | --- |
| Repair | Corrupt a new fixture shard | Recovery read, repair metrics, changed file and verified reread |
| Backfill | Move an old-placement object's data PG | Target PG completion and writes, historical and new reads, final queue and failure checks |
| Metadata migration | Transfer a populated metadata PG | Destination serving, transfer back, restart, repeat transfer and verify retained data |
| Route change | Change the acting set with versioned data present | Route installation, optional control-plane restart, retained reads, listings and new writes |

`events.tsv` saves Unix timestamps in microseconds as milestones occur.
`scenario.json` gives offsets from foreground measurement. Trigger and progress
must both fall inside the foreground window. Final verification may take longer.
Keep `foreground.json`, `metrics.log`, the script log and `uat-exit`. Failed
smokes can leave partial artifacts. An absent terminal milestone is inconclusive.
A nonzero client exit still fails the pair when the standalone smoke checks
pass. Inspect error counts, including HTTP status codes for empty HEAD
responses. The client disables SDK retries.

## Multihost schedules

Use `scripts/multihost-workload` on a disposable
`scripts/uat-multihost-raft --start-cluster` deployment. Use Python 3.11+
on the coordinator and each Linux host, synchronized clocks, batch SSH and
binaries compatible with all hosts. Check the storage mounts and physical
devices on every host before comparing IO. Distinct machine IDs alone cannot
establish independent disks. Each host runs separate frontend, control and
storage processes. Each generator signs requests to its own frontend over
HTTP. Use an isolated network. The cluster uses TLS between peers.

This example uses the default remote root, an unused port range and a new
lifecycle directory. Replace the hosts and addresses for your deployment.
Keep the startup output private because it contains disposable credentials.

```bash
umask 077
cargo build --release -p argmin-s3 --bin argmin-s3
cargo build --release -p s3-tests --bin s3-workload
work=$(mktemp -d)
scripts/uat-multihost-raft --start-cluster --lifecycle-root "$work/registry" \
  --hosts argmin-test@grey1.local,argmin-test@grey2.local,argmin-test@grey3.local \
  --addresses 10.0.0.2,10.0.0.3,10.0.0.4 --port-base 26320 --pg-count 16 \
  --binary "$PWD/target/release/argmin-s3"
record=$(echo "$work"/registry/*.record)
id=$(basename "$record" .record)
workload=(scripts/multihost-workload --record "$record" --client target/release/s3-workload)
fixtures=scripts/fixtures/workload
```

Create the dedicated unversioned bucket once. The first frontend listens on
the base port plus four. The remote shell reads its own cluster credentials.

```bash
bucket_request() {
  ssh argmin-test@grey1.local bash -s -- "$id" "$1" <<'REMOTE'
set -eu
cd "/home/argmin-test/argmin-soak/argmin-multihost-raft-$1"
printf 'user = "argmin-multihost-primary:%s"\n' "$(cat material/s3-secret-access-key)" |
  curl -fsS --config - --aws-sigv4 aws:amz:us-east-1:s3 -X "$2" http://10.0.0.2:26324/s3-workload-5
REMOTE
}
bucket_request PUT
"${workload[@]}" prepare "$work/plan.json" "$fixtures/multihost-dataset.json"
"${workload[@]}" run "$work/plan.json" "$fixtures/distributed.json" "$work/first"
"${workload[@]}" reset "$work/plan.json"
"${workload[@]}" run "$work/plan.json" "$fixtures/distributed.json" "$work/repeat"
```

Use a fresh plan and output directory for a different client count. Append
`--clients 1` to `prepare` to run on just the first frontend. All hosts still
participate in process checks. The coordinator streams the same binary to
temporary directories via SSH and checks its digest and the cluster manifest.
It saves the plan before issuing conditional ownership claims. Keep this file
for reset and cleanup. Never run two commands against the same plan at once.

Object count, concurrency, payload cap and arrivals are totals. Each client
gets its own prefix, worker seed and contiguous range of global object indices.
Prepare, reset, PUT and verified GET use the aggregate seed and global index
for payload bytes. Changing client count preserves the full set of payloads.
Allocate at least
one worker per client and one object per worker. The optional bandwidth cap
is divided statically. Unused capacity stays with that client. Arrival slots
rotate across clients continuously across phases, including sparse phases.
A common seed selects the mix by global slot. Each slot expires at the next
aggregate arrival or phase end. Changing client count preserves the offered
mix and timing but changes key placement, caches and frontend fan-out.

Supply a phased schedule with `sample_ms`. The coordinator takes seven clock
probes per client over existing SSH connections before and after the run.
It uses the smallest uncertainty at each end and includes the coordinator
in the spread bound (`--skew-ms 10` by default). Clients translate the common
start into monotonic deadlines. Increase `--lead-seconds` from five if
preflight finishes too late. Clock probes cannot detect every transient step.

- `launch.json` records the intended start, inputs, hashes, hosts and initial
  probes when preflight succeeds.
- `client-N.json` contains the exit status, client CPU seconds and raw report
  when available. Preserve these files for the histograms and missed reasons.
- `summary.json` includes collection issues and, for complete runs, phase
  and interval counts and percentiles merged from histogram counts.
  Process CPU and IO snapshots include launch and collection time. They
  cannot show when a worker stalled or establish a backlog trend.

A missing client, wrong assignment, clock violation, incomplete timeline or
observed server restart invalidates aggregation. Misses and failed actions
retain complete measurements and return nonzero. Inspect the issues and
client exits before using results. After a disconnect verify that remote
clients have stopped before resetting or cleaning up. A partial prepare can
leave prefixes without markers. Ownership checks will refuse those prefixes.
Use the disposable cluster shutdown for any remaining data.

```bash
"${workload[@]}" cleanup "$work/plan.json"
bucket_request DELETE
scripts/uat-multihost-raft --lifecycle-root "$work/registry" --shutdown-cluster "$id"
```

Clean up every plan before deleting the bucket. Always shut down the cluster,
including after a failed experiment.

### Private metrics on workload hosts

Add `--frontend-metrics` to `scripts/uat-multihost-raft --start-cluster`
for a [private metrics socket](configuration.md#private-frontend-metrics)
on each host. The launcher prints the mapping and records the path in
each frontend's manifest entry. Frontend N uses `obs/fe-N.sock` below
its remote run directory. Use `--max-inflight 1` for a controlled admission
limit independently of debug HTTP. The existing `--debug-max-inflight`
option still requires debug mode.

For `scripts/uat-s3-tests`, the same metrics flag selects
`$data_dir/sockets/obs-fe-1.sock`. The launcher uses Python 3 to create
or validate its private socket directory before starting services.
Existing unsafe directories and symlinks fail without a permission change.
Multihost setup needs Python 3.11+, procfs and GNU `stat` with directory
creation time support on the launcher and each host for
[cleanup after interruptions](testing.md).

The [standalone collector](#checking-standalone-publication-recovery)
and [replicated recovery audit](#checking-replicated-publication-recovery)
can use this socket. The gauges alone cannot establish recovery or capacity.

### Checking the private metrics listener

Run [`scripts/check-frontend-metrics`](../scripts/check-frontend-metrics)
on Linux as an unprivileged user. It needs Cargo, Python 3.11+, procfs,
curl with SigV4 support and util-linux `unshare` with `--map-auto`.
Enable unprivileged user namespaces and assign the test user subordinate
UID and GID ranges on a dedicated test host. The check fails if it cannot
exercise a second UID. No AWS account or running cluster is needed.

```bash
scripts/check-frontend-metrics
cargo nextest run -p server-http operational_socket_tracks_shared_and_independent_recovery_flights
```

The script verifies that a release build rejects debug HTTP, then builds
and runs the publication-audit and ordinary release binaries in that order.
Each starts with disposable data in `/tmp`, a private Unix socket and a
loopback S3 port. A signed bucket listing checks S3 access. Signed and
unsigned requests with and without forwarding headers must receive S3
errors for metrics and debug paths. A second UID must receive `EACCES`
from `connect`. The script also checks the idle schema, error redaction,
S3 progress and shutdown cleanup.

Four trickling clients hold the four diagnostics slots. The check waits
for each connection to close and validates all 16 queued responses.
Contention may return an empty HTTP 503. At least one queued probe must
return HTTP 200 with the complete idle schema. The accepted socket count
must return to baseline before and after a fresh successful idle probe.
The entire pressure check shares a four-second budget, including two
seconds of tolerance beyond the listener deadline.

The Rust test uses controlled PUTs to observe recovery independently of
HTTP admission. These are functional checks. Do not use their timings
to estimate workload capacity.

### Auditing replicated publications

Use a dedicated, static deployment and the unversioned dataset above.
For a fixed-tail audit, build the server with
`--features test-publication-audit` and build the decoder separately.
This enables request binding and per-PG rows in the runtime map CLI.
It works in release builds without exposing debug HTTP endpoints. Use the same revision on all hosts. Once the plan is
prepared or reset and setup work has settled, run one schedule at a time.

```bash
cargo build --release -p s3-tests --features publication-audit --bin workload-publications
"${workload[@]}" run "$work/plan.json" "$fixtures/distributed.json" "$work/audit" \
  --audit-publications 2 --publication-decoder target/release/workload-publications
python3 -B scripts/_workload_replicas.py "$work/audit"
```

The flag enables mutation recording and takes a minimum tail in seconds
(1 to 86400). Each host checks the decoder digest, opens its storage
process's databases read-only and reports the serving PG routes and log
anchors before dispatch. All hosts participate even with `--clients 1`.
Each acting replica must already have the route epoch and the same
applied position as its peers. A newly provisioned PG still at the initial
epoch can therefore block preflight. Use a seeded fixture covering every PG.

Keep `launch.json`, all `client-N.json` and all `replica-N.json` together.
The launch records the opening snapshots. Each replica file contains
the decoded projections, applied watermarks and both boundaries. Raw
command bytes stay on the storage host. A host rejects histories over
64 MiB. Keep trials short and account for the reader and decoder overhead.

For a fixed-tail audit the coordinator signals the tail after all client
calls have returned or failed. Even after a disconnect it requests the closing history from
each reachable host. If a timed-out client replies before the history
arrives, the coordinator saves its report in `client-N.json` with
`late: true`. Replay flags `late_client_report` and uses the recovered
attempts. Missing reports, missing replicas and incomplete mutation records
also prevent a clean audit. A PUT marker can identify a rejected publication
even when the client record lacks both the operation and request ID.
Replay still checks known attempts against the surviving histories, including
every distinct projection at a disputed log position. A reported abandonment
cannot mask another replica's publication. PUT and DELETE totals count
positions showing each operation, so a disputed position can contribute
to both totals. Replay checks each local chain and compares the two boundary maps,
process identities and PG heads. Every command must appear on precisely
the recorded acting set. Identical observations of one epoch, PG and log
index count once. Different positions remain distinct even for the same
mutation. Poll order and batch sizes may differ. Review `summary.json`
separately for client exits, clock checks, misses and failed actions.

Without `--recovery-timeout`, multihost audit version 1 checks publication
through the fixed tail only. Use version 4 below to check recovery and
rejected generations. Clean up as in the multihost example.

### Checking replicated publication recovery

Use the [multihost example](#multihost-schedules) with a release server
built with `--features test-publication-audit` and add
`--loopback-frontends --frontend-metrics` to `--start-cluster`.
Frontend N serves S3 on `127.0.0.N` on its own host. Use `127.0.0.1`
in the first host's bucket creation and deletion commands. Storage and
Raft keep their configured peer addresses. For controlled admission
experiments only, add `--max-inflight 1` at startup.

Versions 3 and 4 require private metrics on every host. Each agent opens
`obs/fe-N.sock` under its cluster run directory independently of the S3
address. It checks the socket owner, mode, device and inode, the peer
PID and UID and the frontend process start time. Replay binds the
metrics schema and source to the captured host, boot, process and path.
The collector never falls back to debug HTTP.

After preparing the plan, run the audit with an explicit recovery budget.

```bash
"${workload[@]}" run "$work/plan.json" "$fixtures/distributed.json" "$work/recovery" \
  --audit-publications 2 --recovery-timeout 30 \
  --publication-decoder target/release/workload-publications
python3 -B scripts/_workload_replicas.py "$work/recovery"
```

Each host checks the [standalone recovery conditions](#checking-standalone-publication-recovery)
at preflight and after the common minimum tail. Each agent sends a
monotonic exit record before decoding or transferring the report, including
on nonzero exit. The latest observed generator exit starts the minimum
tail. All hosts share the same recovery budget of 1 to 86400 seconds after
that tail. Report collection, coordinator scheduling, command delivery
and the first probe consume time. A host receiving a late command takes
one bounded diagnostic snapshot. It cannot restart the budget.

Keep the following files alongside the launch, clients and replica histories.

- `exit-N.json` identifies the generator, machine, run, status and exit.
  The client file records report receipt independently.
- `timing-N.json` records the requested local window, coordinator send
  and acknowledgement, remote completion and closing clock exchange.
  Version 4 adds the verification request and reply times and the
  confirmation request time on the coordinator. The opening exchange,
  launch clock and timing policy are in `launch.json`.
- `recovery-N.jsonl` streams every numbered wait attempt. The replica's
  `observations` record includes the count, command receipt, local window,
  generator exit if applicable, read batch and confirmation.

Even without `--observe`, the coordinator keeps the shortest of three
monotonic exchanges per host before and after the trial. The timing policy
assumes relative drift within 1,100 ppm and rejects selected exchanges
over 20 ms. Replay checks the closing exchange against that assumption.
It maps each event to an interval using the opening exchange and expands
the uncertainty with elapsed time. The earliest possible probe start must
follow the latest possible tail expiry. The latest possible idle finish
must meet the earliest possible deadline. See the
[replicated deadline](../plans/production-workload-plan.md#replicated-recovery-deadline)
for the calculation. Long runs can exhaust short budgets through clock
uncertainty alone. A definite overrun reports `recovery_timeout`.
Overlapping bounds report `recovery_uncertain`. Both prevent a pass.
A missing exit or inconsistent timing evidence also prevents a pass.

Version 4 brackets the coordinator's wall clock reading with monotonic
timestamps and saves the actual launch lead. For each generator, replay
subtracts its reported duration from its local exit and checks that the
result can accommodate the scheduled and observed start within clock
uncertainty. This includes generators that finish before the last one.
Version 3 lacks the launch clock and uses the minimum one-second lead
after the last opening exchange as a lower bound.

Earlier version 2 captures used debug HTTP and timed recovery from local
command receipt. Replay preserves that interpretation for diagnosis only.

All storage readers continue polling while the coordinator waits for
each frontend, including those without generators. After the wait each
generator issues fresh GETs through its original frontend for keys with
a PUT or DELETE `SlowDown`. Every host confirms idle runtime gauges,
unchanged SQLite data versions and matching applied heads after the last
batch. Replay checks each echoed acknowledgement and compares every
host's verification window with the latest recovery acknowledgement.
All verification replies must precede every confirmation request. Replay
checks remote events against both clock exchanges. For version 3 the
second barrier uses the earliest possible verification completions and
latest possible confirmation starts because the reply times are missing.
A missing participant prevents confirmation.

Inspect `publications.recovery` in host order for wait times, attempts,
status and generation checks. Versions 3 and 4 report elapsed time from the
conservative local tail bound and `finish_bounds_ns` on the coordinator
clock. Keep the independent observations even when a reader fails. If the final scan fails, replay still checks the completed GETs
and reports the incomplete history. It cannot confirm recovery without
a closing watermark. These checks cover the observed publication path on a static deployment. They
cannot certify reclaim drain, future inactivity or sustainable capacity.

### Counting replicated reclaim generations

Use the [release recovery setup](#checking-replicated-publication-recovery)
and rebuild the publication decoder before collecting this evidence.
`--reclaim-history` is opt-in for small, dedicated, unversioned fixtures
with segmented objects. Prepare or reset every key and allow existing
reclaims to drain before starting. Use a fresh output directory each time.

```bash
"${workload[@]}" run "$work/plan.json" "$fixtures/paced-overwrite.json" "$work/paced" \
  --observe --lead-seconds 3 --skew-ms 25 --reclaim-history \
  --audit-publications 2 --recovery-timeout 30 \
  --publication-decoder target/release/workload-publications
python3 -B scripts/_workload_replicas.py "$work/paced"
```

Preserve the command exit status and inspect missed arrivals and failed
requests separately from the audit. To repeat the pressure trials reset
the dataset between runs and substitute `metrics-cost.json` or
`overwrite.json`. The one-second host samples from `--observe` provide a
separate comparison. They can miss entire reclaim lifetimes.

Version 1 of `publication_audit.reclaim_history` adds the following
evidence to the replicated audit.

- At both boundaries, read live generations under each client's object
  prefix. Require all seeded keys on their acting replicas, no other
  live keys under those prefixes and zero initial segment reclaim roots.
- On each observed advance, read the PG's segment reclaim roots in the
  same SQLite transaction as the log position and commands. Save the count
  and SHA-256 of the sorted bucket, key and generation tuples. Check the
  same evidence at both boundaries, including PGs that never advance.
- Replay each replica in log order. Reject repeated or decreasing command
  indices within a PG, even across watermarks. A PUT retires the
  previous generation if present. A live DELETE retires its target.
  A cleanup must remove an outstanding root for that exact generation.
  A later PUT may reuse the number after removal. Compare each replica's
  reconstructed root set at its own watermarks and verify the final live
  keys and generations. Replicas can observe different batches.

Read `publications.reclaims` in the summary. `created`, `removed` and
`remaining` count logical roots once across matching replicas.
`removal_copies` counts physical log copies. Each entry in `pgs` includes
the peak number of outstanding roots after individual commands. PG peaks
may occur at different times. A nonzero closing balance is residual work
even when frontend recovery is idle. Missing or inconsistent evidence
invalidates the audit. A clean history says nothing about retry counts,
eligibility times or physical space returned. The extra queries can
affect the workload and the existing 64 MiB history limit still applies.

### Measuring publication audit cost

Use two fresh [multihost deployments](#multihost-schedules) on the same
exclusive Linux hosts. Keep the build revision, toolchain, release profile,
client, port base, 16 PGs and three local generators fixed. Create a private
directory with `umask 077` and `root=$(mktemp -d)`. For each deployment use
the multihost startup example with `--loopback-frontends`, and use
`127.0.0.1` for the bucket commands on the first host. Save startup output
privately. Use the following directories in place of the temporary
`work` in that example.

1. Set `work="$root/plain-cluster"`, create it, and start the ordinary
   release binary. Create the bucket and prepare the multihost dataset.
   Run `plain-1 tagged-1 tagged-2 plain-2` in that order. Clean up the
   dataset, delete the bucket and shut down the cluster. Retain the plan.
2. Set `work="$root/audit-cluster"`, create it, and repeat startup with
   the release server built with `--features test-publication-audit`.
   Recreate the bucket. Add `--match-plan "$root/plain-cluster/plan.json"`
   to prepare. Build the decoder as in
   [replicated publications](#auditing-replicated-publications). Run
   `instrumented-1 audit-1 audit-2 instrumented-2`, then clean up and shut down.

Run these commands for each trial with `name` set as above. Inspect every
nonzero exit before continuing. Missed arrivals and SlowDown are measured
outcomes. Preserve the evidence and investigate any other errors before
reusing the keys.

```bash
opts=()
case "$name" in
  tagged-*|instrumented-*) opts=(--record-mutations) ;;
  audit-*) opts=(--audit-publications 2 --publication-decoder target/release/workload-publications) ;;
esac
"${workload[@]}" reset "$work/plan.json"
"${workload[@]}" run "$work/plan.json" "$fixtures/audit-cost.json" "$work/$name" \
  --observe --lead-seconds 3 "${opts[@]}"
```

Replay with `python3 -B scripts/_workload_cost.py "$root"`. The report keeps
each repeat separate. Compare plain against tagged for client recording and
generation changes, tagged against instrumented for server request binding
across deployments, and instrumented against audit for live history capture.
The deployment change also changes process state and placement in time.
Check completed work, errors, missed arrivals and root counts alongside
latencies. This short comparison cannot establish sustainable throughput.

Each host's `cpu_ms_per_s` reports Python agent CPU (including ordinary
sampling and any history reader) and separate decoder CPU. Both use counter
deltas between complete samples inside the phase, excluding skew margins.
The decoder uses host clock ticks and can round down to zero over short
intervals. Phase totals sum these rates across hosts. Client CPU covers the
entire generator run. The rates exclude
server CPU, SSH, setup, finalization and offline replay. Replica bytes
measure saved JSON size. All trials include ordinary host observation.
The fixed tail excludes recovery probes and rejected-generation checks.
Use the following comparison for recovery on release builds.

### Measuring private metrics and recovery cost

Use the [multihost setup](#multihost-schedules) with three dedicated Linux
hosts, cgroup v2, 16 PGs, EC 1+1 and loopback S3. Keep the port base, host
order, toolchain, storage configuration, client and dataset fixed.
Use the same `--max-inflight` setting on all four deployments. The launch
and summary record `s3.max_inflight_requests` as `max_inflight_requests`,
using `"default"` when omitted from the manifest. Replay rejects a missing
field or a change between deployments, including a switch from the default
to an explicit value. Build
ordinary and [audit](#auditing-replicated-publications) release servers
separately. Keep the binaries, revision and private evidence. No debug HTTP
endpoint is needed.

Create `root=$(mktemp -d)` with `umask 077`. For each deployment below,
create `work="$root/DIRECTORY"` and use it as the lifecycle and plan
directory in the multihost example. Enable `--loopback-frontends` at
startup. Use `127.0.0.1` for the bucket requests on the first host. Create
the bucket and prepare `multihost-dataset.json` with three generators.
After the first deployment add `--match-plan "$root/off1-cluster/plan.json"`
to prepare. Clean up the dataset, delete the bucket and shut down each
deployment before starting the next. Keep the plans and trial directories.

| Directory | Release server | Startup option | Trial names in order |
| --- | --- | --- | --- |
| `off1-cluster` | Ordinary | None extra | `disabled-1` |
| `enabled-cluster` | Same ordinary binary | `--frontend-metrics` | `enabled-1 scrape-1 scrape-2 enabled-2` |
| `off2-cluster` | Same ordinary binary | None extra | `disabled-2` |
| `audit-cluster` | Publication audit | `--frontend-metrics` | `bound-1 fixed-1 recovery-1 recovery-2 fixed-2 bound-2` |

For each trial, set `name` from the table and reset the same keys. Use
the same launch tolerance throughout. The example uses 25 ms. Check the
actual spread in each report.

```bash
mode=scrape
opts=()
case "$name" in
  disabled-*) mode=disabled ;;
  enabled-*) mode=enabled ;;
  scrape-*) ;;
  bound-*) opts=(--record-mutations) ;;
  fixed-*|recovery-*)
    opts=(--audit-publications 2 --publication-decoder target/release/workload-publications)
    if [[ $name == recovery-* ]]; then opts+=(--recovery-timeout 30); fi ;;
esac
"${workload[@]}" reset "$work/plan.json"
"${workload[@]}" run "$work/plan.json" "$fixtures/metrics-cost.json" "$work/$name" \
  --observe --metrics-cost "$mode" --lead-seconds 3 --skew-ms 25 "${opts[@]}"
```

Inspect nonzero exits before resetting the keys. Preserve missed work and
SlowDown responses. Investigate other errors and incomplete evidence.
The [schedule](../scripts/fixtures/workload/metrics-cost.json) begins with
six idle seconds before warmup. Every complete idle sample must show zero
reclaim roots on every host. The final seven seconds measure drain separately.
Report root counts per host because a logical root can appear on multiple
replicas.

`--metrics-cost` requires `--observe`. All three modes check the deployed
configuration and sample CPU for the frontend, storage and control services
alongside the ordinary host counters. Enabled mode checks socket and process
identity without sending a request. Scrape mode also opens a fresh private
connection once per second per host. The audit deployment keeps this cadence
and mutation recording fixed. Bound mode runs without log readers. Fixed
mode records history through a two-second tail. Recovery mode adds the
[replicated checks](#checking-replicated-publication-recovery).

Replay all twelve trials with the following command.

```bash
python3 -B scripts/_workload_metrics_cost.py "$root" > "$root/results.json"
```

The report retains each repeat. Phase CPU values are milliseconds per wall
second summed across hosts, with per-host values under `hosts`. The service
rates use cgroup `usage_usec`. Observer CPU includes the Python agent,
periodic sampler and any history reader. Decoder CPU uses host clock ticks.
Generator CPU covers the whole client run. SSH and coordinator CPU are
outside these measurements. Each rate uses complete observations within
the phase, excluding the launch skew margins. Periodic scrape latency
includes peer checks and response parsing. Inspect `periodic_scrapes` for the
whole schedule, including samples that straddle phase boundaries.
`combined_scrapes` pools the individual readings across hosts. Recovery
wait attempts and their latency appear separately under `recovery`.

The `success_per_s` rate uses successful completions in each phase's time
bins. Work dispatched earlier can finish in the current phase, including
during drain. Phase action totals, failures and latency follow arrivals.

Compare `success_per_s`, missed demand, `slow_down`, `other_errors`, action
latency and per-operation request latency together. A failed request may
retire a worker and change subsequent demand. Treat this as a short cost
experiment. Different cluster startups and variation across repeats limit
causal conclusions.

## Comparing release builds

Use `scripts/workload-regression` with two fresh, dedicated
[multihost deployments](#multihost-schedules). Keep the host order, addresses,
mounts, PG count, EC shape, bucket, worker budget and client binary fixed.
Build each server from a clean checkout using the same toolchain and
`cargo build --locked --release -p argmin-s3 --bin argmin-s3`. Build the
release workload client **once**. Keep the server and client binaries and
their Git revisions with the evidence. The revision supplied to the runner
is an operator label. The deployment and workload tools record binary hashes.

The [default recipe](../scripts/fixtures/workload/regression.json) takes about
16 minutes per deployment. Choose thresholds and durations before looking at
results. Each round rotates the first profile. A trial resets the same keys,
warms up for five seconds, offers 20, 60 and 120 actions/s for ten seconds
each, then 360/s for five seconds and 20/s for ten seconds. It ends with
12 seconds of zero arrivals. After two rounds, each profile gets a separate
120-second soak at 20/s with the same warmup and drain. The generator checks
every GET. Resets rewrite objects and can create reclaim work. These trials
model repeated load on a warm cluster. Check the first sample of every phase
for residual debt before interpreting a change as an effect of this phase.

Run the next block from the repository root with the first deployment active
and the bucket created. Use the `record`, `workload`, `fixtures` and
`bucket_request` variables and function from the multihost example. Keep
`evidence` outside the lifecycle root. Set `revision` to the deployed server's
full Git commit ID and `client` to the same executable used in `workload`.

```bash
evidence=$(mktemp -d)
client=$PWD/target/release/s3-workload
side=first
mkdir "$evidence/$side"
"${workload[@]}" prepare "$evidence/$side/plan.json" "$fixtures/multihost-dataset.json"
```

For **both** deployments, run the series and collect the trace counters
before cleanup. Keep SSH access available for the duration.

```bash
plan=$evidence/$side/plan.json
results=$evidence/$side/results
scripts/workload-regression run --revision "$revision" --record "$record" \
  --client "$client" --plan "$plan" --recipe "$fixtures/regression.json" --output "$results"
"${workload[@]}" traces "$plan" "$results"
```

Inspect the results even when the series exits successfully. The underlying
coordinator returns nonzero on missed or failed actions. The series continues
through observed saturation and S3 SlowDown responses. It stops on collection
errors or unexpected request errors. Keep partial directories for diagnosis.
After reviewing a completed trial with unexpected request errors, use the
same run command with `--resume` to start only the remaining trials. Record
the pause when interpreting starting debt. The runner validates existing
reports and refuses incomplete or out-of-order directories. The comparison
retains the errors and exits nonzero after writing the report. Use a fresh
output directory for a rerun. Delete the dataset and bucket and shut down
the first deployment as above. Start the second with a different
server binary. Refresh `record`, `id`, `workload` and `revision`, and create
the bucket. Keep the original `evidence` directory.

```bash
side=second
mkdir "$evidence/$side"
"${workload[@]}" prepare "$evidence/$side/plan.json" "$fixtures/multihost-dataset.json" \
  --match-plan "$evidence/first/plan.json"
```

This reuses the exact namespaces on a different cluster. Each prefix still
requires a successful conditional owner claim. Repeat the series and trace
collection block and clean up the second deployment. Run the comparison
offline, placing the baseline directory first, regardless of execution order.

```bash
scripts/workload-regression compare "$evidence/first/results" "$evidence/second/results" \
  "$evidence/comparison.json"
```

### Interpreting release trials

The comparison replays the schedule and checks the trial order, cluster,
hardware description, client and server identities, plans, clock bounds,
raw client reports and aggregate counts. Distinct deployments can have
different cluster IDs and server hashes. Keep the role layout and runtime
configuration identical. The comparison cannot detect every environmental
difference such as unrelated disk traffic or a change to a systemd quota.

- A short step passes with at least 100 completed actions, scheduled-to-finish
  p99 at most 200 ms, no failed actions, at most 1% missed arrivals and
  median reclaim growth at most two roots per host. Growth compares the
  last and first five complete samples, or equal shorter halves. This is a
  screening threshold. It does not measure age or prove eligibility.
- `passing_steps` stops at the first rate that fails any repeat. Inspect
  `steps` for the full range of per-trial observations, including isolated
  higher passes. `soak_confirmed` additionally requires the low-rate soak,
  its warmup and final drain to pass. Thirty-second windows show drift by
  response completion time, with misses charged to their due bins.
- `recovered_and_drained` requires both the recovery step and drain in every
  stepped trial. The last two complete scans on every host must have zero
  rows after the last completion bin and before the deadline. `clear_by_us`
  bounds the second clear observation in the final run of zeros, measured
  from the start of idle time. A missing confirmation leaves the drain open.
- `--observe` samples CPU ticks, block device counters, free space, network
  bytes and all durable object reclaim rows once per second. It opens every
  PG database read-only and releases each SQLite snapshot after one count.
  Use only a static, dedicated deployment with all PGs on each host.
  Each `host-N.json` records the observer's hashed machine ID, deployment
  hash, trial start and samples. The reader checks the expected host and
  trial and verifies the sample digest stored per machine in `summary.json`.
  Keep these files together. Older bare arrays lack this evidence and are
  rejected. Counts can overlap across replicas.
  Never sum them to estimate logical work. A one-second sample can miss
  short peaks. Device busy time refers to the filesystem's block device.
- `traces.json` contains selected event counts from each role's local trace,
  excluding the configured clock tolerance at both phase boundaries.
  [PG lock waits](#storage-pg-lock-waits) separate successful acquisition
  after contention from deadline exits. Blocked-wait
  messages may repeat for one waiter. Trace events can include background
  requests. An RPC contention event need not cause a client-visible failure.
  If a role's first or last timestamp does not cover a window, its counts
  are null. A missing trace file fails trace collection.

These budgets belong to the fixture. A short pass at a higher rate gives
no sustained guarantee there. Treat an unverified payload, incomplete
sample coverage, resource saturation at the generator or unmeasured critical
worker debt as a reason to withhold a production capacity claim.

### Confirming a higher step

Use a separate experiment directory and fresh deployments. Prepare each one
with `--match-plan` pointing at the original plan. This example selects the
two profiles that passed the 120/s step in the December trials.

```bash
jq '.profiles = ["read-heavy","mixed"] | .soak_only_rate = 120' \
  "$fixtures/regression.json" > "$evidence/upper.json"
```

Use the same run and compare commands with `--recipe "$evidence/upper.json"`
on each run. This mode skips stepped trials, retains the low-rate warmup,
holds the requested step for the full soak and checks the same drain budget.
A null recovery result means no overload-to-recovery transition was tested.

To investigate generator concurrency independently, the December follow-up
used this command on the current deployment after the main series and before
cleanup. The longer idle period affects only drain observation.

```bash
mkdir "$evidence/followup"
jq '.concurrency = 24 | .phases[-1].duration_ms = 75000 | .max_seconds += 63' \
  "$results/write-heavy-step-1.json" > "$evidence/followup/extended.json"
"${workload[@]}" reset "$plan"
"${workload[@]}" run "$plan" "$evidence/followup/extended.json" \
  "$evidence/followup/extended" --observe
"${workload[@]}" traces "$plan" "$evidence/followup"
```

Expect a nonzero workload exit under saturation. Keep the new raw reports
separate from the matched series. Changing the worker count also changes
how keys are split among workers.
