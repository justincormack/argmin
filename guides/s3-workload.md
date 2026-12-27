<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# S3 workloads

`s3-workload` drives an existing S3 endpoint through the SDK. Use it to replay
a seeded mix of requests against Argmin and compare operation counts, payload
bytes and latency distributions. This covers the first two slices of the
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

Run `python3 -B scripts/_workload_test.py` to check the offline analysis.
