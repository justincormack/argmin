# Production workload and performance testing plan

> **Active** as of 2026-12-31. The [workload client](../guides/s3-workload.md)
> includes [local timeline collection](../guides/s3-workload.md#collecting-a-local-timeline).
> [Interference checks](../guides/s3-workload.md#verifying-interference) now run on disposable local servers.
> [Multihost schedules](../guides/s3-workload.md#multihost-schedules) preserve aggregate demand across generator counts.
> The [recovery replay](#direct-put-recovery-release-replay) recorded four PUT 500s before the fix and none after it.
> [Slice 8](#slice-8-worker-debt-and-admission-instrumentation) is in progress.
> [Replicated reclaim history](#replicated-reclaim-history) counts logical roots across acting replicas.
> The [release audit comparison](#release-audit-cost) measures live publication capture.
> [Slice 8a](#slice-8a-private-frontend-metrics) provides private operational metrics.
> [Slice 8b](#slice-8b-release-recovery-evidence) checks standalone and replicated release recovery.
> [Matched trials](#private-metrics-and-recovery-cost) measure private metrics and recovery cost.
> The [reclaim replay](#reclaim-discovery-replay) measures discovery and worker
> attempts. [Capacity-triggered discovery](#capacity-triggered-discovery) now
> shortens the wait after a PG regains queue capacity.
> See the [roadmap](README.md#active-plan-inventory).

Slice 1 uses a single size and unversioned bucket, a unique manifest-owned
prefix, and disjoint per-worker slots. The three initial profiles use seeded
uniform selection and bounded overwrites. Later slices add locality, append
workflows and distributed clients. The first TLS smoke
on grey2 used separate client and server processes, 32 objects of 8192 bytes,
four workers and 200 operations per profile. It verified the command workflow
only. The multihost capacity gate remains open.

Slice 2 adds [independent arrivals](../guides/s3-workload.md#phased-schedules),
a bounded worker pool with no waiting queue, application payload pacing,
PUT-GET and HEAD-GET workflows, churn and metadata-heavy profiles and
per-phase action and request results. Ramps and periodic demand use explicit
steps. A controlled-clock endpoint exercises stalls, saturation and recovery.
The grey2 TLS smoke exercised a step into saturation and recovery. It used
the same machine for both processes. Broader
backup and analytics workflows, variable sizes, multipart and versioned
datasets remain future workload coverage.

Slice 3 joins scheduled client intervals with Linux host, process and loopback
server metrics. The [paired reclaim smoke](../guides/s3-workload.md#paired-reclaim-experiment)
compares the same foreground schedule with and without a concurrent overwrite
client. On grey2 the second pair showed 2 versus 12 peak outstanding roots,
56 versus 378 observed reclaim completions and zero final outstanding in both
runs. The control recorded no increase in reclaim errors or PG capacity
deferrals. The overwrite run recorded 10 errors and 238 deferrals. The
aggregate samples cannot establish which roots these affected or when those
roots finished. All 320 foreground actions completed in the control. With the writer,
240 completed and 80 missed admission at the generator. These short debug
runs validate collection only. They mix foreground writes and reclaim costs.
The HTTP connector does not expose separate connection pool waits. Oldest
eligible age and authoritative durable backlog also need additional signals.
Keep those gaps explicit in capacity studies.

## Slice 4 interference evidence

The [runbook](../guides/s3-workload.md#verifying-interference) separates
worker outcomes from foreground client exits. Local debug runs on grey2
exercised the following checks.

- A read-only foreground completed 785 HEAD-GET workflows. Of 608 scheduled
  PUT-GET overwrites, 487 completed and 121 missed admission at the client.
  During overlap the sampled maxima were 97 durable writer roots, 11
  outstanding roots and seven PGs due by checkpoint distance. Two clean
  observations confirmed drain 31.6 seconds after observed writer exit.
  Reclaim counters increased by ten errors and 185 capacity deferrals.
  This run cannot attribute individual retries to completions.
- Expiration, multipart abort and empty bucket deletion each took eight
  verified entries to zero in S3 listings. Lifecycle used an accelerated sweep
  clock. The physical audit ran with a one-second pass interval and 2048
  extra objects. During 300 read workflows it recorded two pass completions,
  32 physical PG scans, 4230 file visits and zero incomplete scans.
- A first backfill fixture put the foreground bucket on PG 0. That PG
  stayed in Peering through the 20-second activation deadline. Placement
  now excludes the moving PG from foreground bucket and object metadata,
  including the ownership marker. The next run completed the transition
  and checked both objects. No worker deadline changed.

On grey3 the idle control, burst and paced writer runs each completed
785 foreground HEAD-GET workflows with 64 objects per prefix. The burst
completed 479 of 608 writer workflows and missed 129. At the first zero
outstanding sample 127 ms after observed writer exit, 65 durable roots
remained. Drain was confirmed at 41.4 seconds. At 25 arrivals per second
the paced writer completed all 600 workflows with no observed reclaim errors
or capacity deferrals. Peak durable roots fell from 71 to one, four PGs
were simultaneously due by checkpoint distance, and the clear was confirmed
at 1.13 seconds. Different writer durations and scan offsets limit comparison.

Each topology smoke ran on fresh processes on one machine and issued
300 HEAD-GET workflows over 30 seconds. All background checks passed.
Each movement experiment exited nonzero for foreground errors.

| Trigger | Failed workflows | Server SlowDown responses | Terminal verification after foreground start |
| --- | ---: | ---: | ---: |
| Corrupt shard and recovery read | 0 | 0 | 0.9 s |
| PG backfill and control-plane restart | 64 | 64 | 17.5 s |
| Backfill repeat with separate metrics files | 39 | 39 | 7.6 s |
| Route change alone | 18 | 18 | 4.3 s |
| Route change and Raft control-plane restart | 57 | 57 | 25.3 s |
| Metadata migration and transfers back | 83 | 83 | 65.1 s |

The metadata run reached the first destination in 12.6 seconds. The
foreground ended before the final transfers. The client saw 22 GET
`SlowDown` errors and 61 HTTP 503 HEAD responses. The movement
experiments showed runtime map refresh failures and zero request admission
timeouts, storage RPC errors and HTTP 500 responses. Investigate route
availability across transitions before treating these errors as load
saturation. The route-only run reproduced errors without restarting.
Its control plane also has a different topology, so the difference in
counts cannot be assigned to restart alone. In the first backfill run,
spot checks truncated the periodic metrics file. The final summary and
client counts agreed. A repeat using separate files retained 31 samples.
These trials do not establish a capacity limit.

## Slice 5 multihost checks

On 2026-12-28 grey1, grey2 and grey3 each ran a separate frontend, storage
process and Raft authority on host-local NVMe with XFS. Storage and control
traffic crossed the private network. Generators shared hosts with the services.
The [replay](../guides/s3-workload.md#multihost-schedules) uses 16 PGs,
96 objects of 8192 bytes, seed 42 and 12 total workers.

The initial three-generator runs repeated 32 payloads across 96 keys because
the client seed and local index used overlapping XOR inputs. We repeated
the trials using fresh datasets with the aggregate seed and global object
index. Before measurement we read every object through S3 and verified that
both datasets contained 96 distinct SHA-256 hashes matching in global order.

In the corrected debug runs, one generator and three generators each completed
all 320 actions successfully. Scheduled counts agreed in every 250 ms interval
and operation counts matched by phase. The three-client clock spread bound
was 5.854 ms.

For a slow peer trial we limited only grey3's disposable storage service to
20% of one CPU using the systemd runtime CPUQuota property. Its cgroup
recorded 122 additional throttling periods. Of 320 arrivals, 183 found all
local workers busy and 137 completed, including one GET SlowDown response.
The last phase still missed six of 20 arrivals. After restoring the unlimited
quota and resetting the dataset, all 320 actions succeeded in a fresh run.
This does not measure time to recovery. Stopping one generator in a read-only
run suppressed aggregation. A separate 1 ms skew limit rejected launch with
a 5.864 ms bound.

These checks validate the harness only. For slice 6 isolate generator costs,
capture worker and device timelines, repeat steady controls and interference
on release builds and measure recovery across the fault transition.

## Slice 6 release comparison

On 2026-12-28 we ran release servers from `7d93f43c` (current) then
`0ba7374c` (baseline) with Rust 1.99.1 on x86-64 Linux. The server changes
between these revisions add shard scavenger counters. The same release
client from `7d93f43c` ran on each host. We used fresh deployments on
grey1–3 with the slice 5 topology and dataset, matching keys, 12 total
workers, no SDK retries and full GET verification. Follow the
[release replay](../guides/s3-workload.md#comparing-release-builds) with
the baseline directory first in the comparison.

**Both builds sustained 20 actions/s for two minutes in all three profiles**
under this fixture's budgets. Every 20/s soak completed 2,400 actions without
misses or errors. Each host ended with two consecutive empty reclaim scans
within the 12-second idle window. The table shows scheduled-to-completion
p99 histogram upper bounds rounded to milliseconds. The short steps lasted
ten seconds and each had to pass twice. Rates are aggregate actions/s.

| Profile | Baseline 20/s p99 | Current 20/s p99 | Short steps passing on both | First higher pressure tested |
| --- | ---: | ---: | --- | --- |
| Read-heavy | 74 ms | 66 ms | 20, 60, 120 | At 360/s the baseline missed 7 and 14 of 1,800. Current missed 23 and 37. |
| Mixed | 74 ms | 74 ms | 20, 60, 120 | At 360/s the baseline missed 718–817 and current missed 488–524 of 1,800. |
| Write-heavy | 115 ms | 66 ms | 20 | At 60/s the baseline missed 25–110 and current missed 18–51 of 600. |

The read-heavy stress results straddle the 1% missed-arrival budget.
Two five-second bursts per build give insufficient evidence to attribute the
difference to the revision. Across the main series the baseline recorded
13,717 verified GETs, five SlowDown and three InternalError responses.
Current recorded 13,979 verified GETs and four SlowDown responses.
Every recorded miss was a busy worker. A failed mutation retires its worker
for the rest of that run, reducing available concurrency.

### Sustained checks at the higher rate

We repeated the two-minute soaks at 120/s on fresh deployments for the
profiles that passed both short steps. Each had 14,400 scheduled actions.
The baseline ran first in this additional pair.

| Profile and build | Missed | SlowDown | p99 | Reclaim drain | Within budgets |
| --- | ---: | ---: | ---: | --- | --- |
| Read-heavy baseline | 12 | 0 | 61 ms | Clear | Yes |
| Read-heavy current | 46 | 3 GET | 61 ms | Clear | No |
| Mixed baseline | 104 | 1 GET | 90 ms | 6, 3 and 7 rows left | No |
| Mixed current | 264 | 2 PUT | 98 ms | Clear | No |

All five current SlowDown responses had the trace cause
`store_metadata_command_contention`. The three grey2 GET failures clustered
within 75 ms and each lasted about 502 ms. The mixed workload completed the
first 30 seconds without misses, then missed 105, 52 and 107 arrivals in
successive 30-second windows. Both profiles met the latency budget despite the errors.
Storage trace coverage was incomplete for four baseline grey3 and one
current grey2 phase windows. The request traces and replica scans are separate.

For current, the highest sustained point verified here is 20/s in each
profile. We saw failures at 120/s for read-heavy and mixed, and already
at the short 60/s step for write-heavy. The intermediate 60/s read-heavy
and mixed points have only ten-second evidence. These observations leave
the boundaries open. The baseline passed the 120/s read-heavy soak once.
Repeat across independent deployments before attributing any difference to a
build. These runs do not establish production capacity or generator headroom.

### Pressure and recovery

Write-heavy traffic is the first case to investigate. On current, from
20 to 60 actions/s, the two trials went from 50–54 to 612–635 recorded PG
metadata session waits across storage nodes. Frontend PG-capacity deferral
events rose from zero to 21–33. The busiest device's peak one-second busy
time rose from 41–45% to about 87%, reaching about 97% at 120/s. At 60/s
dispatch delay p99 stayed below 0.4 ms while action p99 reached 524–590 ms.
These signals show concurrent device pressure and metadata serialization.
They cannot apportion the delay. Trace event counts include background
work and repeated attempts. Thirteen baseline grey2 storage windows lacked
full trace coverage. Missing counts remain null.

At 20/s after stress, latency could recover before debt cleared. For example,
the first current write-heavy repeat completed 198 of 200 recovery actions
with 82 ms p99. The final idle scans still counted 58, 37 and 55 reclaim
rows on the three hosts. Across the stepped trials, three of six baseline
and five of six current trials missed the 12-second drain deadline. Neither
build passed both recovery and drain on both repeats of any profile.
Some trials started with debt from reset or prior load. The largest initial
warmup sample was 59 rows on one host. These results describe an ordered
series. The scans do not distinguish eligibility, age or logical duplicates
across replicas.

In a separate current write-heavy run, doubling concurrency to 24 still
left 20 of 600 arrivals unserved at 60/s, one SlowDown and 786 ms p99.
At 120/s, 645 of 1,200 missed. All hosts confirmed zero by 3.05 seconds
into a 75-second idle observation. This single follow-up cannot explain the
different drain times. Grey3's storage trace did not span the final
two active follow-up windows. The [safety scan](../crates/storage/src/maintenance/reclaim.rs)
can wait 60 seconds after a clean pass. Record scan position and per-root
age to test whether the scan phase accounts for the variation.

### Direct PUT recovery failures

Three PUTs returned HTTP 500 InternalError on the baseline. The harness
stopped after each affected trial. We inspected the request traces and
resumed with the next unstarted trial. All failures remain in the comparison.
These pauses gave background work additional time, so compare initial
reclaim counts before drawing conclusions about build differences.

| Write trial and offered rate | Frontend | PG, epoch, log index | Duration | Trace ID |
| --- | --- | --- | ---: | --- |
| First, 60/s | grey2 | 9, 11, 636 | 10.028 s | `62a3b7d1720e52474023a4920f71b461` |
| First, 120/s | grey1 | 2, 11, 408 | 681 ms | `4836ad4b87a2d17b5d413ed595425920` |
| Second, 120/s | grey3 | 11, 11, 1607 | 10.057 s | `fe344358a23bb7169c0d07154a38b3eb` |

The two longer requests each recorded ten timed-out recovery admissions
and exhausted the ten-second authorized recovery handoff budget. Both
mapped to `store_metadata_consistency_failure`. The shorter request recorded
`published_pending_recovery`, then
`metadata_command_awaiting_authorized_recovery`.
Another frontend logged an applied direct PUT at each matching PG, epoch and
index. These records lack a full command identity. An overwrite uses the same
bytes as its predecessor, so even a matching GET cannot resolve which request
published the generation.

The [direct PUT recovery path](../crates/storage/src/cluster/payload_operations.rs)
was unchanged between the compared revisions. Subsequent two-frontend tests
reproduced both error labels. A remote frontend could apply the command on
every acting node and clear the slot while the local PUT kept waiting for a
process-local notification. A late conflict with a different key could also
send the PUT into cancellation while recovery still blocked generation release.

The [regression tests](../crates/storage/src/cluster/local/tests/direct_put.rs)
now require confirmation from durable application evidence after a missed
notification and a bounded wait for an unrelated transferred contender before
retrying installation. These tests establish the failure mechanisms. The
archived trials retain their original 500s and cannot establish the exact
generation published by each request.

## Direct PUT recovery release replay

On 2026-12-28 we compared the recovery fix `22530955` to its immediate
parent `c261daaf`. This isolates the recovery change from later commits.
Both builds used Rust 1.99.1 and the same release client built at `22530955`.
We reused the slice 6 key ranges, 96 objects of 8 KiB, 16 PGs, three grey
hosts, 12 workers, schedules, GET verification and budgets. We ran the fixed
build first for the main series. Both deployments then ran the separate
24-worker write-heavy check with a 75-second idle window. For the 120/s
soaks we reversed the build order on two fresh deployments.

### Errors and recovery

| Experiment | Pre-fix PUTs | Pre-fix 500s | Fixed PUTs | Fixed 500s |
| --- | ---: | ---: | ---: | ---: |
| Main series | 7,088 | 2 | 7,056 | 0 |
| Extended write-heavy check | 1,426 | 2 | 1,390 | 0 |
| Higher-rate soaks | 3,597 | 0 | 3,628 | 0 |
| **Total** | **12,111** | **4** | **12,074** | **0** |

PUT counts include warmups and error responses. The four pre-fix 500s
took 641–746 ms and all reported `metadata_command_recovery_transferred`.
Two occurred during the 360/s stress phases of the second mixed and
write-heavy trials on grey3, PG 10. The other two occurred in the extended
check at 60/s and 120/s. Each trace shows a drain of a generation reservation
or direct PUT reaching `published_pending_recovery`. The runner paused for
inspection after each affected main trial and resumed with the next trial.
We retained all failures. The pauses gave the pre-fix deployment extra
time to drain. Neither build reproduced the earlier ten-second 500.
The [regression tests](../crates/storage/src/cluster/local/tests/direct_put.rs)
exercise that path deterministically.

Each build received 65,200 scheduled actions including overload. The pre-fix
run missed 7,396 and recorded 14 SlowDown responses. The fixed run missed
8,527 and recorded six PUT and three GET SlowDown responses, all traced to
metadata command contention. All 32,816 successful pre-fix GETs and 31,969
successful fixed-build GETs passed verification.

### Capacity observations

All six 20/s soaks completed all 2,400 scheduled actions without errors.
The pre-fix build passed all three profiles. On the fixed build, read-heavy
passed the soak itself, but its second short 20/s step exceeded the 200 ms
p99 budget at 213 ms. Mixed and write-heavy each ended the 12-second idle
window with one reclaim row on grey1 and one on grey2. Rows may overlap
across replicas. As a result, **no fixed-build profile met the combined
short-step and 20/s soak gate**. All six fixed-build stepped trials passed
both recovery and drain.

At 60/s both fixed-build write-heavy steps completed all 600 actions at
131 ms p99. Reclaim growth on grey1 reached five and four rows against
a budget of two. At 120/s the same trials missed 492 and 460 arrivals out
of 1,200. With 24 workers the fixed build missed 39 of 600 arrivals at
60/s and 570 of 1,200 at 120/s. Adding workers did not clear the pressure.

The two-minute 120/s soaks scheduled 14,400 actions per profile. Neither
build passed either profile. Read-heavy had one GET SlowDown per build.
Mixed exceeded the reclaim growth budget and missed the 12-second drain.

| Profile | Build | Missed arrivals | p99 | Final reclaim rows on grey1, grey2, grey3 |
| --- | --- | ---: | ---: | --- |
| Read-heavy | Pre-fix | 111 | 61 ms | 0, 0, 0 |
| Read-heavy | Fixed | 132 | 61 ms | 0, 0, 0 |
| Mixed | Pre-fix | 124 | 90 ms | 5, 5, 8 |
| Mixed | Fixed | 1 | 82 ms | 4, 3, 7 |

The fixed run supports the recovery change, but one matched series cannot
establish an error rate or a performance regression. Generators shared the
service hosts. Eleven pre-fix and ten fixed storage trace windows lacked
full coverage. Client reports and host scans passed validation. Measure
worker debt through the full scan cycle and repeat the short read-heavy
steps before using them as controls for capacity changes.

## Reclaim diagnostic replay

Two additional grey2 runs used temporary per-root tracing and read-only
checks of all 16 metadata databases. These explain mechanisms that reproduce
the original signals. The trace identifies roots across attempts within
each replay only. Trace totals cover the whole command, including periods
outside adjacent metric samples.

- The first replay logged 13 retryable errors. All 13 roots later completed.
  The second logged 16 errors on 15 roots. Every error came from
  [draining another pending command](../crates/storage/src/cluster/request_ops/object_operations.rs)
  before publishing the reclaim deletion. The returned error was
  `MetadataCommandAwaitingAuthorizedRecovery`. The [worker](../crates/storage/src/maintenance/reclaim.rs)
  retains this work and applies a 100 ms PG cooldown. All 15 completed
  before the second run ended.
- A full [per-PG admission queue](../crates/storage/src/cluster/local.rs)
  defers new roots at two outstanding objects per PG. Deferred roots have
  durable records but no outstanding entry. The first replay logged 272
  deferrals on 136 roots. The second logged 244 on 122 roots. In the latter,
  [metadata apply](../crates/storage/src/cluster/payload_operations.rs)
  and the [operation routes](../crates/storage/src/cluster/operation_routes.rs)
  each attempted to enqueue those stale generations. This ratio is specific
  to these runs.
- Immediately after the second run, the outstanding gauge was zero but
  `object_segments_reclaims` still held 122 rows. The [durable scan](../crates/storage/src/maintenance/reclaim.rs)
  waits 60 seconds after a clean pass, selects at most one payload root per
  PG per pass and follows up after one second when it finds work. The
  first replay's final completion was logged about 54 seconds after the
  client finished. All 136 capacity-deferred roots then had completion
  events and the durable tables were empty. In the second replay, 44 of
  the 122 remaining rows were in one PG. The first observed decrease was
  28 seconds after the run and all 122 had completed by the first empty
  database observation at 75 seconds.

Treat foreground recovery, queue drain and durable drain as separate results.
Until authoritative backlog and age metrics exist, extend local observations
through the scan cycle and verify the durable state independently. The
[worker plan](background-worker-throttling-plan.md#reclaim-worker) tracks the
instrumentation and scheduling question.

## Decision this work supports

For a given topology, dataset and workload, how much traffic can the cluster
sustain while meeting foreground latency and error targets **and** keeping up
with background work? A short throughput peak can hide hours of reclaim debt.
Measure the highest tested sustainable rate, the first failing rate and the
reason for failure. Leave the boundary open if the test never crosses it.

This plan owns the generator, experiments and evidence. The
[production backpressure plan](production-backpressure-plan.md) owns admission
policy. Keep the existing [feedback loops](../guides/feedback-loops.md) enabled
and their configuration fixed for baseline runs. Record any overrides.

Keep [correctness soak](../scripts/uat-correctness-soak) for transitions and
[forced overload](../scripts/uat-forced-overload) for failure shapes. Neither
establishes production capacity. Use the [performance guide](../guides/performance.md)
for component benchmarks when investigating a bottleneck.

## Workload model

Version the scenario and save its fully resolved configuration. Separate the
application's behaviour from the arrival schedule and the cluster experiment.
This lets us replay a read-heavy workload at several rates or during repair.

Start with these illustrative percentages of logical actions. A multipart
upload is one upload action. Report each constituent request and retry
separately. The table gives starting hypotheses for successful operations on
a populated dataset. It makes no claim about typical S3 traffic.

| Profile | GET | HEAD | Upload | Delete | List | Access pattern |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Mixed | 50 | 15 | 20 | 5 | 10 | Several buckets, recent reads and occasional overwrites |
| Read heavy | 80 | 10 | 5 | 2 | 3 | Popular subset plus a long tail, include range reads |
| Write heavy | 10 | 5 | 70 | 10 | 5 | Append new keys in bursts and read recent writes |
| Small object churn | 30 | 10 | 30 | 25 | 5 | Bounded live set with repeated overwrites and deletes |
| Metadata heavy | 10 | 40 | 5 | 5 | 40 | Dense prefixes, pagination and version listing |

Also model workflows whose actions depend on earlier results. For backup,
seed a full snapshot, upload incremental changes, restore selected objects
and expire old generations. For analytics, discover partitions, read ranges
of large objects and publish results. Include direct and streaming PUT,
multipart completion and abort, CopyObject, UploadPartCopy and occasional
bucket configuration operations. Measure action mix, request mix and byte mix
independently. Compare these and access locality with available deployment
measurements before labelling a profile representative.

Record the following inputs for each scenario.

- Object count, live bytes, working set relative to cache, weighted size
  distributions by action, multipart thresholds and part sizes.
- Tenant and bucket skew, uniform or Zipfian keys, hot prefixes, recency,
  overwrite frequency, object lifetime and deliberate misses. Include paired
  hot and cold placement groups (PGs) where placement can be verified.
- Versioning, lifecycle, encryption and retention settings. Track versions,
  delete markers and incomplete uploads separately from visible keys.
- Client count, connection reuse, deadlines, retry policy, bandwidth and
  network delay. Run with retries disabled for diagnosis and with realistic
  SDK retries to measure amplification.
- Seed, phase durations, arrival model, resource ceilings, target percentiles,
  error budgets, maximum eligible work age and drain deadline.

Choose reads and deletes from known live keys unless misses are intentional.
Keep separate key ownership per writer by default. Use dedicated contention
scenarios for shared keys. Record ambiguous writes and reconcile before using
them as known state. Sample deterministic payloads for verification. Refer
concurrent history checks to [distributed correctness testing](distributed-correctness-testing-plan.md).

## Execution and safety

Build a standalone Rust workspace tool using the existing S3 SDK conventions.
Keep the request path independent of server internals. A coordinator assigns
deterministic key ranges, seeds and rate shares to remote clients. A separate
cluster driver handles provisioning, placement checks and fault injection.
A collector joins results by run, phase, host and time.

Prepare, verify, warm up, measure, drain and clean up as distinct phases.
Persist a manifest for reuse, including dataset generation and initial state.
Restore equivalent state before comparisons. Record cold and warm cache runs
separately. Reusing a mutable dataset without accounting for accumulated
versions and pending cleanup invalidates comparisons.

Require an explicit endpoint, dedicated namespace and limits on requests,
bytes, duration and concurrency. Refuse cleanup outside manifest ownership.
Allow interrupted cleanup to resume, including version and multipart removal.
Report retained data. Exclude credentials and signed URLs from artifacts.
Keep administrative faults restricted to disposable test clusters. Any AWS
comparison is a separate explicitly authorized, cost-bounded experiment using
the repository's AWS test conventions.

## Load scheduling

- Fixed concurrency models bounded client pools. Record the drop in offered
  rate as service slows.
- Open-loop scheduling assigns arrivals independently of completion. Use
  monotonic deadlines and bounded pending work. Count missed arrivals and
  scheduling delay. Never silently drop samples or replay a missed interval
  as a burst. Measure latency from scheduled arrival and from actual dispatch
  through response body completion to expose coordinated omission.
- Support constant rates, bandwidth caps, ramps, steps, bursts, periodic
  demand and long steady phases. Track client CPU, network, pool waits and
  dispatch lag. Repeat with more generators to distinguish client saturation
  from cluster saturation.

## First controlled experiment

1. Populate a mixed dataset. With fixed settings, ramp offered load to locate
   the first latency, error or backlog violation. Repeat near that point at
   constant rates. Record the initial backlog and time to steady state.
2. Replay a low, medium, near-limit, overload and low sequence. Hold each
   step across multiple worker cycles. Run a matched control without extra
   background work, then repeat with a known reclaim backlog. Record the
   actual backlog at each transition and confirm the worker did run.
3. Keep low traffic flowing during recovery. Measure response delay,
   overshoot, repeated admission changes, longest gap in useful progress and
   time to return to the baseline backlog range. Stop at the declared drain
   deadline and report remaining work.
4. Repeat with one source of interference at a time. Use expiring objects,
   abandoned multipart uploads, empty bucket deletion after object cleanup,
   audit of a large physical PG, metadata checkpoint pressure, known damage
   repair, backfill, migration and Raft restart or route changes. Then combine
   the expensive cases. Include a slow peer and separate frontend processes.

For long-running work, arrange eligibility before measurement or extend the
run through the real cadence. Label accelerated timers separately. A quiet
worker with no eligible work tells us nothing about starvation.

## Evidence for capacity decisions

Collect time series alongside phase summaries. Record clock offsets and
uncertainty across hosts, process restarts, missing samples and fault events.
Use bounded metric labels and merge histogram counts before computing
percentiles. Keep per-run results and sample counts, including sparse tails.

| Source | Required observations |
| --- | --- |
| Clients | Scheduled, dispatched, missed, completed and successful actions and bytes, attempts, p50/p95/p99/p99.9 by operation and size, first byte and full body, timeouts, EOF, HTTP 500, SlowDown and OperationAborted |
| Frontend and storage | HTTP and RPC admission waits and denials by class, active sessions, bytes in flight, per-PG pressure and completion rates |
| Workers | Eligible arrivals, useful completions, queue and outstanding depth, oldest eligible age, denial duration, last progress, step time and bytes processed |
| Hosts and Raft | CPU, memory, disk throughput and latency, IO queue depth, free space, network, commit and apply latency, replication lag and checkpoint duration |

Save machine-readable configuration, dataset manifest, build revisions,
topology, hardware, raw samples, histograms and a human-readable comparison.
Record unavailable signals explicitly. A missing gauge cannot establish zero
backlog. For each class compare arrivals and completions in consistent units,
check backlog and age trends, and distinguish delayed eligibility from ready
work. Track scan cursor progress even when there is no queue.

Predeclare tolerances, observation windows and repeat count. Report spread
across matched trials. A sustainable point meets the latency and error budgets,
delivers the requested load within tolerance, shows no persistent growth in
eligible debt and drains induced backlog within budget. A finite repair must
show progress and meet its completion target. Treat insufficient observations,
client saturation and missing critical metrics as inconclusive. Surface any
correctness failure independently of performance.

## Delivery and acceptance

| Slice | Acceptance test |
| --- | --- |
| 1. Single client | Prepare a seeded dataset, run mixed, read-heavy and write-heavy profiles at fixed concurrency, verify sampled reads and export histograms. Test seed replay, accounting, interruption and cleanup isolation. |
| 2. Scheduling | With a controlled clock and a delayed endpoint, prove arrivals stay independent of completions, pending work stays bounded and missed arrivals remain visible. Add workflows and phased schedules. |
| 3. Collection | Join client, worker and host timelines. Test histogram merging, restarts and missing samples. Reproduce the reclaim experiment locally. |
| 4. Interference | Verify each background scenario creates the intended eligible work and records its progress and drain outcome. |
| 5. Multihost | Partition a fixed aggregate rate across remote generators. Check for duplicate keys, clock skew and lost clients. Run separate frontends and storage nodes on independent disks or IO scheduling domains over real transport. |
| 6. Regression evidence | Compare matched release builds across repeated trials and sustained soaks. Publish per-profile sustainable ranges, bottlenecks and recovery results with replay instructions. |
| 7. Post-fix release baseline | Completed in the [direct PUT recovery replay](#direct-put-recovery-release-replay). Retain the failures and the open capacity questions. |
| 8. Instrumentation | Reconcile eligible work, progress and durable debt across worker cycles. Attribute waits and rejections to the resource and request class. Prove [write publication accounting](#write-publication-evidence) before slice 9. |
| 9. Capacity curves | Bound foreground and sustainable rates per workload. Report useful throughput under overload and identify the first failing budget. |
| 10. Client response | Compare independent arrivals, fixed concurrency, SDK retries and adaptive pacing. Score [pacing and demand fulfilment](#excess-demand-and-verdicts) separately. |
| 11. Overload and recovery | Test sustained excess demand, correctness, fairness and recovery against the measured rates. |
| 12. Broader workloads | Repeat the measurements with realistic size distributions, workflows and controlled interference. |

Small local runs validate the harness. Use dedicated multihost runs for
capacity decisions and longer soaks to detect drift. Hand the backpressure
plan a reproducible baseline for each proposed policy change, including the
failing case, unaffected control classes and evidence of generator headroom.

## Sustained capacity and client backpressure

The first fixed-build write-heavy step at 120 actions/s illustrates the
measurement problem. All 708 dispatched actions succeeded, but 492 arrivals
found every worker busy. Scheduled-to-completion p99 reached 786 ms. No
`SlowDown` reached the client in that step. Across the replay, the nine
fixed-build `SlowDown` responses took 502–838 ms. The current client disables
SDK retries and retires a worker after a failed mutation. A fall in dispatch
rate alone cannot tell us whether explicit backpressure worked.

Keep admission settings fixed through these measurements. Report the observed
behaviour even when it fails the desired criteria. The
[backpressure plan](production-backpressure-plan.md) owns any policy changes.

### Correctness at every rate

Apply these checks from the lowest control through the highest overload.
Report every attempt, even if a later retry succeeds. Any pressure-induced
HTTP 500 or other unexpected 5xx, EOF, connection reset, timeout, ambiguous
mutation, incorrect result or payload mismatch fails the correctness check.
Preserve the trace and reconcile affected writes before reusing their keys.

Expect a prompt S3 `503 SlowDown` for capacity rejection. Verify the S3 code
where the response carries it and use server evidence for bodyless responses.
Keep genuine S3 semantic errors and injected faults separate. Verify that
rejected writes did not publish and that required cleanup completed. Return
the committed result for a known publication. If publication is uncertain,
fail closed and investigate. Never relabel an unknown outcome as retryable
overload to meet an error budget.

### Slice 8. Worker debt and admission instrumentation

Start with reclaim and coordinate with the
[worker plan](background-worker-throttling-plan.md#reclaim-worker). For each
worker class, record newly eligible work, useful completions, retries,
deferrals, queued and in-flight work, durable backlog, oldest eligible age,
last progress, scan position and duration. Measure resource use and time
waiting for a permit, metadata session or IO. Separate ready work from
future eligibility and count logical work once across retries and replicas.

Join these signals to client and server timelines. For each request class
measure admission wait, denial reason, active work, service time and time
to rejection. Distinguish foreground and worker traffic. Record the limit
in effect and when each signal was sampled.

Replay the case where the outstanding gauge reaches zero with durable roots
remaining. Cross at least one full safety scan and verify the counts against
independent storage observations. Test a deferred PG, a retry, a worker
restart and missing samples. Show which work waited for discovery, which
was blocked after discovery and which completed. Mark gaps as inconclusive.

#### Reclaim discovery replay

The [standalone check](../guides/s3-workload.md#replaying-discovery-after-the-queue-empties)
joins scanner and object worker metrics to independent SQLite observations.
On 2026-12-29 a local debug server with 16 PGs on disk ran the
`read-through-drain.json` and `overwrite.json` schedules against separate
64-object prefixes with 8192-byte objects. All 785 reader and 608 writer
workflows completed. The first post-writer observation at zero outstanding
still showed 43 durable rows. The next observation confirmed the count with
no active attempts and 39.05 seconds until the next scheduled scan.

- The first periodic pass finished by 39.38 seconds after observed writer
  exit. Two batches visited all 16 PGs in 2968 microseconds of combined
  scan time. Nine PGs had rows and discovery queued nine roots. Five had
  completed by the first sample after the pass.
- PG 7 alone held 16 rows. Discovery visits at most one row per PG per
  pass and waits one second between retry passes. Including the periodic
  pass, 16 passes queued 43 rows. The worker recorded 43 completions
  from the idle baseline to confirmed drain at 55.88 seconds. The next
  clean pass restored the safety interval.
- Across the entire collection the worker recorded 608 completions, 141
  deferred attempts, 10 recovery retries, 60 PG cooldown deferrals and no
  terminal failures. The older sparse event series showed nine errors
  between adjacent foreground samples. It omits events before the first
  sample carrying the series. Aggregate totals cannot prove which attempts
  belonged to which roots.

An exploratory run on tmpfs at the original rate produced no sampled reclaim
pressure. With the server pinned to one CPU on tmpfs, 1520 arrivals over
7.6 seconds and writer concurrency 20, 1098 overwrites completed and 422
missed admission at the generator. There were 616 rows at zero outstanding,
600 at the first observation after the safety pass and 34 remaining at the
120-second deadline. The collector rejected drain. These runs exercised
different conditions on a shared machine and establish no capacity limit.

The initial captures predate the inspection-error counter. A fresh local
disk replay with that counter recorded all 16 PG visits, zero inspection
errors and 59 worker completions for 59 residual rows. Drain was confirmed
at 57.13 seconds. Reanalysis of the raw samples with the HTTP and SQLite
ordering check reproduced the result. The workload command exited nonzero
because the generators missed 20 writer arrivals and one reader arrival.
All dispatched workflows succeeded. The replay overlapped local validation.

#### Replicated reclaim history

On 2026-12-31 three [release trials](../guides/s3-workload.md#counting-replicated-reclaim-generations)
on grey1–3 used the audit server from `73859aba`, a new test decoder,
16 PGs, EC 1+1 and private frontend sockets. Three generators shared
12 workers, 96 seeded 8 KiB objects and a 25 ms launch tolerance.
Each trial started with zero segment reclaim roots. The publication reader
continued through a two-second tail and recovery with a 30-second budget.

| Schedule | Completed / offered | PUTs | DELETEs | Logical removals | Replica copies of removals | Highest PG peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Mixed profiles and 60/s pressure | 978 / 1,000 | 512 | 94 | 514 | 1,028 | 3 |
| PUT-GET at 80/s | 376 / 608 | 376 | 0 | 376 | 752 | 3 |
| PUT-GET at 25/s | 600 / 600 | 600 | 0 | 600 | 1,200 | 2 |

The mixed trial missed 22 arrivals in the 60/s phase. The faster PUT-GET
trial missed 232. No dispatched requests failed. These two workloads
failed their delivery checks despite clean histories. All nine frontend
recovery checks reached idle. The three audits reconciled 4,560 logical
commands against 9,120 observed replica advances with no log gaps.
All 1,490 newly retired generations were removed by the final snapshots.
In the mixed run a PUT to a previously deleted key created no reclaim.

In the 25/s control, summing only positive one-second root count changes
by PG gave 14, 15 and 15 on the three hosts. The logs recorded 1,200
replica removals over that run. Net changes miss roots created and
removed within an interval, and summing hosts double counts replicated
work. Use the generation history for durable work counts. The SQL checks
add measurement cost and cover sampled applied positions. They cannot
independently inspect every intermediate state inside a batch.

The next step is to tie attempts, deferrals and actual eligibility to
these generations. Neither creation time nor removal establishes how long
a worker could have made progress. The capacity gate remains closed.

#### Capacity-triggered discovery

After a PG rejects a payload root at its outstanding limit, the next
completion on that PG requests a scan. The scanner coalesces requests
between passes and shortens a long idle wait to the existing one-second
retry delay. It preserves the cursor, admission checks, eight-PG batch
limit and one-root-per-PG selection. [Early passes](../guides/s3-workload.md#replaying-discovery-after-the-queue-empties)
do not count as periodic safety scans. The normal safety interval still
covers lost hints and work discovered after restart.

On 2026-12-29 the standalone debug disk replay used 16 PGs, 64 objects of
8192 bytes per prefix, `read-through-drain.json` and `overwrite.json`.
The initial sample had 22.91 seconds until periodic discovery. One
capacity reschedule was visible by 0.52 seconds and the first additional
pass finished by 1.77 seconds. The first zero-outstanding observation
after the burst still had 66 durable rows and 539 worker completions.
By 28.27 seconds all 605 completions were visible. The next clean pass
restored the safety interval. From baseline through that pass, 26 passes
visited 416 PGs in 156245 µs of combined scan time, with six admission
denials and zero inspection errors.

The collector confirmed drain 20.63 seconds after writer exit. All
dispatched workflows succeeded, with three writer and five reader misses.
The run exited nonzero. Compilation overlapped recovery and later sample
gaps invalidated the admission timeline. A tmpfs trial had no sampled
reclaim pressure. Neither trial establishes sustainable capacity.

A repeat on disk after validation had no sampling or drain issues.
The first additional pass finished by 1.65 seconds with 21.51 seconds
originally left on the timer. Through the next clean pass, discovery
visited 304 PGs in 144817 µs across 19 passes. The collector confirmed
drain 13.50 seconds after writer exit. One periodic pass later started
and finished. The worker recorded 600 completions, nine recovery retries
and zero terminal failures. There were no inspection errors. All 785
read workflows and 600 dispatched overwrites succeeded. Eight of 608
writer arrivals missed busy generator slots, so the run exited nonzero.
These runs test discovery timing. Keep the capacity gate closed and
measure fairness and scan cost on larger maps under sustained pressure.

#### HTTP and maintenance admission

The [local timeline](../guides/s3-workload.md#reading-admission-timing)
now reports listener admission by HTTP method and maintenance decisions
by class. The HTTP gate runs before S3 operation selection. Count waits
through the decision and measure permit lifetime through the final owner.
A worker can be denied repeatedly before it makes progress. Its permit
decision time excludes delays between attempts.

For the diagnostic, use the paired `foreground.json` and `overwrite.json`
schedules on fresh standalone servers with 16 PGs, two 64-object prefixes
and 8192-byte objects. Set `ARGMIN_MAX_INFLIGHT_REQUESTS` to 32 and then
one, leaving the five-second request wait budget and worker limits unchanged.

Local debug replays on 2026-12-29 measured the following results. Counts
of missed workflows cover both schedules in full. HTTP wait means and
maintenance denials cover complete adjacent samples inside the 12-second
foreground window. Both clients contribute to the HTTP counters.

| HTTP permits | Foreground missed / 320 | Writer missed / 608 | Mean GET wait | Mean PUT wait | Backfill scan denials | Routine checkpoint denials |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 3 | 12 | 5.17 µs | 6.03 µs | 0 | 0 |
| 1 | 146 | 309 | 132.92 ms | 130.18 ms | 37 | 9 |

Both collectors exited nonzero for busy generator slots. Every dispatched
workflow succeeded. Neither run recorded HTTP admission timeouts or an
increase in SlowDown responses. With one permit the server sampled up to
10 GETs and eight PUTs waiting. Foreground pressure deferred backfill
discovery and routine checkpoint recording. Reclaim reached eight active
permits in both runs and recorded no admission denials.

The bounded generators missed demand before the HTTP wait budget expired.
These short runs demonstrate queueing and worker deferral. They do not
establish sustainable rates, client convergence or durable drain. A separate
HTTP test exhausts the semaphore and verifies the timeout counter alongside
the actual 503 SlowDown response.

#### Storage RPC admission replay

The [RPC timeline](../guides/s3-workload.md#storage-rpc-admission) measures
six admission classes per live client pool. It checks the sampled write
limit against completion and progress occupancy and reconciles admissions
and releases against active permits. The verifier checks total, shared,
lease and static class limits, including the pending-envelope subset of
completions. Active writes can exceed a newly reduced cap. Changes in live
pool identities or the process registration count invalidate the window,
as do incomplete samples.

On 2026-12-29 the same paired schedules ran against a debug frontend
and a separate storage process on a local Unix socket, with 16 PGs, one
storage node and the default RPC wait budgets. The remote frontend clamps
the HTTP limit to the RPC limit. The original 32-permit HTTP configuration
therefore admitted at most eight concurrent requests in the eight-slot
RPC trial. A third run set the HTTP limit explicitly to eight with 32 RPC
slots to match that effective HTTP limit. Each trial
used two fresh 64-object prefixes with 8192-byte objects. The table counts
successful RPC admissions that waited for capacity over the complete
samples in the foreground window. Workflow misses cover both full schedules.
These original trials predate the registration counter and cannot exclude
pools that appeared and disappeared between scrapes.

| RPC limit | Effective HTTP limit | Sampled write cap | Completion waits | Progress waits | Start-write waits | Read waits | List waits | Missed / 928 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 32 | 13–28 | 0 | 0 | 0 | 0 | 0 | 48 |
| 8 | 8 | 1–6 | 2977 | 794 | 384 | 1200 | 211 | 2 |
| 32 | 8 | 21–28 | 0 | 0 | 0 | 0 | 0 | 1 |

All three runs exited nonzero for busy generator slots. Every dispatched
workflow succeeded. No trial with the default budgets recorded a storage
admission timeout or SlowDown. With HTTP fixed at eight, 5566 of 38623
successful admissions waited for capacity at the lower RPC limit. No
admissions waited at the higher limit. The short runs cannot establish a
throughput advantage or sustained capacity.

A fourth run used eight effective HTTP permits and eight RPC slots with
the bulk RPC wait budget reduced to 1 ms. The control budget stayed at
one second. The collector recorded 46 admission timeouts in its window,
matching the process counter increase from one to 47. Read accounted
for 34, start-write for ten and list for two. The first blocking limit
was the whole pool in 36 cases and shared capacity in ten.

The two clients missed 135 arrivals and reported 22 failed workflows,
all SlowDown responses across 11 PUTs, ten GETs and one DELETE. The
server SlowDown counter also rose by 22. The collector exited nonzero.
The RPC counters include worker traffic and cannot link individual
timeouts to client responses. These observations do not prove rejected
writes were unpublished. The 1 ms setting was diagnostic only.

After adding the registration counter, all four configurations ran again.
Every scrape reported two cumulative registrations and one live pool
with ID 2 in each frontend process. All four RPC summaries reproduced
from raw samples without collection issues.

| RPC / HTTP limits | Bulk budget | Admissions | Waited | Timed out | Missed / 928 | Failed workflows |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 / 32 | 250 ms | 38376 | 0 | 0 | 14 | 0 |
| 8 / 8 | 250 ms | 38819 | 4669 | 0 | 1 | 0 |
| 32 / 8 | 250 ms | 38814 | 0 | 0 | 1 | 0 |
| 8 / 8 | 1 ms | 34435 | 1532 | 24 | 71 | 13 |

All four reruns exited nonzero due to busy generator slots. The 1 ms
trial also returned SlowDown on 11 PUTs, one GET and one LIST. The
server counted 13 SlowDown responses. There were no other client errors.

#### Object payload lease admission replay

On 2026-12-29 the same paired schedules ran against a fresh local debug
frontend and storage node per trial. HTTP concurrency stayed at eight.
The [RPC timeline](../guides/s3-workload.md#storage-rpc-admission) now
includes two additional classes for object payload lease session permits.
The earlier RPC tables count only the six original classes. Use the
verifier from `0ac89fdd` to replay the pre-lease registration trials.

All three windows contained 96 complete samples. Raw counter differences
matched the lease summaries and replay reproduced them without collection
issues. Acquisition and hold times below are totals across broad permits.
Every admitted broad permit had a matching release in the window by count.

| RPC limit | Bulk budget | Broad admitted | Waited | Timed out | Acquisition µs | Hold µs | Missed / 928 | SlowDown |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 250 ms | 768 | 0 | 0 | 603 | 1015233 | 8 | 0 |
| 8 | 250 ms | 735 | 260 | 0 | 191680 | 2060281 | 50 | 0 |
| 8 | 1 ms | 636 | 21 | 3 | 6613 | 845357 | 128 | 24 |

At eight slots with the default budget, 35% of successful broad admissions
waited. The short-budget run recorded 47 timeouts across all eight classes.
Three were broad leases first blocked by a full pool, with 3161 µs total
time to rejection. Clients reported SlowDown on 12 PUTs, ten GETs and two
LISTs, matching the server total. No other client errors occurred. All
three runs exited nonzero for missed arrivals. These aggregate observations
cannot attribute a client failure to a particular lease wait.

All shard-location counters stayed zero. The [snapshot handoff](../crates/storage/src/cluster/request_ops/leased_object_snapshot.rs)
retains the broad lease on the selected nodes for these reads. It needs no
second lease session. The permit tests exercise both kinds, including a
broad waiter blocked by existing shard leases. The runs measure client
session admission only. A granted permit does not prove a successful
storage-node lease acquisition.

#### Metadata command session replay

The [session timeline](../guides/s3-workload.md#metadata-command-sessions)
now breaks down the client cost of opening and holding an explicit PG
critical section. Use `c0ed7c0e` for the earlier lease replay without these
series.

On 2026-12-29 each configuration ran twice with the same paired schedules,
64 objects of 8192 bytes per prefix, a fresh local debug frontend, one
storage process on a Unix socket and storage tracing enabled. HTTP
concurrency stayed at eight and RPC wait settings stayed at their defaults.
These are means in microseconds per successful stage completion. Each
trial used 96 complete foreground samples. Raw differences and replay
matched all six summaries.

| PGs | RPC slots | Run | Sessions opened | Permit µs | Connect µs | PG lock µs | Held µs | Missed / 928 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 32 | 1 | 2052 | 1.30 | 23.52 | 233 | 4136 | 0 |
| 16 | 32 | 2 | 2088 | 1.42 | 24.77 | 257 | 5298 | 16 |
| 16 | 8 | 1 | 2018 | 87.06 | 26.23 | 245 | 4269 | 13 |
| 16 | 8 | 2 | 2042 | 40.62 | 23.55 | 239 | 4058 | 1 |
| 1 | 32 | 1 | 760 | 2.06 | 30.18 | 1062 | 2900 | 626 |
| 1 | 32 | 2 | 738 | 1.99 | 31.00 | 1192 | 2934 | 634 |

With 16 PGs, reducing RPC capacity raised mean permit acquisition time in
both runs. The PG lock round trip stayed near a quarter millisecond. With
one PG and 32 slots, permit acquisition stayed near two microseconds while
the mean lock round trip exceeded one millisecond. More than two thirds of
arrivals missed dispatch. Every dispatched workflow succeeded. No session
opening failures or SlowDown responses occurred. The five runs with misses
exited nonzero. A successful response rate alone would hide these misses.

Storage traces ended before the last scrape, even with a post-run LIST in
the second series. Full-window trace counts are unavailable. Using
`_workload_remote.trace_counts` from the first complete sample to the
81st (exclusive, about ten seconds) gave 5075 and 5155 successful PG lock
waits with one PG, totalling 15.61 and 16.49 seconds across concurrent
callers. With 16 PGs the four runs recorded 646–1239 waits totalling
1.07–2.93 seconds each. Storage counts include [individual commands](../crates/storage/src/storage_node_server.rs)
acquiring a guard as well as explicit sessions. These totals cannot assign
a fraction of client latency to the PG queue. Trace span alone cannot rule
out dropped events. Treat this as diagnostic evidence only.

#### Storage PG lock replay

On 2026-12-29 the [storage trace breakdown](../guides/s3-workload.md#storage-pg-lock-waits)
separated individual commands and explicit sessions. The same paired
schedules ran with eight HTTP permits, 32 RPC slots and default budgets.
Each trial used a fresh debug frontend and storage process, a Unix socket,
64 objects of 8192 bytes per prefix and synchronous storage tracing. The
order was 16, 1, 1, 16 PGs. A separate PUT after collection extended the
storage trace beyond the last scrape. The window starts at the first
complete foreground sample and excludes the timestamp of the last one.

**Missed notification.** The [wait loop](../crates/storage/src/storage_node_server/admission.rs)
dropped and reacquired the table mutex after checking the FIFO and before
entering the condition variable wait. A release in that gap could notify
the waiter before it started sleeping. The first ticket then delayed the
whole PG until another notification or the 50 ms poll.

A diagnostic build checked whether the ticket was first and the PG free
under the mutex immediately before sleeping. With one PG, 11 and 39 such
sleeps took 555253 and 1969234 µs respectively, including reacquiring
the mutex. With 16 PGs, nine and seven such sleeps took 4484 and 2876 µs.
Other PGs can wake the same condition variable. The diagnostic trials
missed 823 and 641 arrivals with one PG and 45 and zero with 16 PGs.

The fix keeps the mutex through the condition variable's atomic unlock.
A test hook that must run outside the mutex rechecks eligibility on return.
The regression releases the owner in that gap and verifies zero sleeps.
FIFO order, the poll interval, deadlines and admission limits are unchanged.

**Fixed build.** All four windows covered 96 complete samples. Independent
raw event counts, durations and maxima agreed with both trace groupings.
Wait time sums concurrent successful waiters. The last three columns give
shares of that time. The initial holder can change during a wait.

| PGs | Run | Missed / 928 | Waits | Wait µs | Max ahead | Pending envelope requester | Session requester | Session held initially |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 1 | 28 | 976 | 2501142 | 4 | 66.3% | 2.5% | 72.4% |
| 1 | 1 | 715 | 3554 | 11372910 | 7 | 68.3% | 3.7% | 39.1% |
| 1 | 2 | 558 | 7000 | 8433197 | 7 | 69.6% | 2.8% | 47.0% |
| 16 | 2 | 4 | 611 | 999935 | 3 | 72.5% | 2.1% | 75.5% |

Every dispatched workflow succeeded. All four runs exited nonzero due
to busy generator slots. No PG lock timeout or client SlowDown occurred.
The runs differ in dispatched work, and synchronous tracing adds overhead.
These short trials cannot establish a throughput gain or sustainable rate.
The dominant waiting operation was reading the pending envelope. Trace
the callers and repeated probes per logical command before changing retry
policy. The initial holder counts alone cannot identify which work consumed
the time inside a session.

Remaining work includes per-generation eligibility and retry attribution,
delays between permit checks, RPC caller attribution, IO and other worker
debt. Creation time alone cannot establish eligibility. Keep the capacity
gate closed.

#### Direct PUT command contention

On 2026-12-29 a temporary frontend diagnostic counted calls through the
pending-envelope helpers by caller, including empty observations. With one
PG the busiest callers were direct PUT preparation, generation reservation
and inspection after a failed snapshot-sensitive install. Multiple callers
observed the same command. These counts alone cannot distinguish a retry
by one request from independent requests waiting for the same command.
The earlier [recovery work](completed/multihost-transition-plan.md) already
coalesces drains of an exact command within a frontend.

Fresh direct PUTs chose a candidate index before checking registered
shards and reading their contents. Moving those reads before construction
alone still gave 9414 and 9447 probes in two exploratory one-PG runs.
The [changed path](../guides/object-concurrency.md) also keeps one local
FIFO turn through construction and the first insert. The primary checks
the proposed position in the pending-slot transaction. An independent
frontend can still win. The loser must recheck its snapshot.

Each comparison used fresh debug frontend and storage processes on tmpfs,
a Unix socket, eight HTTP permits, 32 RPC slots, EC 1+0 and two 64-object
prefixes with 8192-byte objects. The paired `foreground.json` and
`overwrite.json` schedules offered 928 workflows. Both builds logged probes
after preparation through collector exit, including background work. Build
and insert columns count probes after direct PUT build conflicts and shared
snapshot-sensitive pending-slot conflicts respectively. Both are subsets
of total probes. Rows are in execution order.

| PGs | Build | Completed | Missed | Probes | Per completion | Build conflicts | Insert conflicts |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1b149756 | 641 | 287 | 9392 | 14.65 | 447 | 1605 |
| 1 | Changed | 778 | 150 | 9067 | 11.65 | 1072 | 123 |
| 1 | Changed | 817 | 111 | 8788 | 10.76 | 1066 | 87 |
| 1 | 1b149756 | 665 | 263 | 9033 | 13.58 | 533 | 1409 |
| 16 | Changed | 928 | 0 | 4180 | 4.50 | 6 | 5 |
| 16 | 1b149756 | 928 | 0 | 4173 | 4.50 | 0 | 4 |

All dispatched workflows succeeded and all timelines passed collection
checks. Each one-PG run exited nonzero for busy generator slots. Fewer
collisions reached insertion, but more were observed during construction.
Further work should attribute repeated build attempts and generation
probes to logical requests across frontends. These short instrumented
trials cannot establish sustainable capacity.

#### Local admission experiment for direct PUT

On 2026-12-29 temporary builds of `d4a75097` repeated the paired schedule
above, tagging generation reservation and commit steps by reservation ID
inside a single frontend. In the first one-PG control, each of 575 IDs
entered each stage once. The generation loop made 2545 initial probes and
the commit loop made 2746. One ID reached 35 generation probes and another
reached 53 commit probes. Of 575 commits, 359 hit a build conflict. The
frontend entered payload validation 1664 times, including 1089 attempts
that subsequently hit a build conflict. These are repeated attempts within
requests. They do not measure bytes read or count every storage RPC.

A separate FIFO per object PG let one local writer at a time enter a
selected stage and stay through publication. When both stages participated,
they shared the queue and released their turns between stages. Existing PG
locks, primary checks and recovery were unchanged. The first trials waited
up to the stage deadline. The table shows pending-envelope probes across
all callers per completed workflow and p99 dispatch-to-completion histogram
bounds in milliseconds, pooled across phases for each client.

| PGs | Queued stages | Completed / 928 | Probes per completion | Build conflicts | Foreground p99 | Overwrite p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Neither | 783 | 11.59 | 1089 | 295 | 655 |
| 1 | Both | 892 | 4.20 | 50 | 147 | 180 |
| 1 | Generation | 780 | 10.20 | 1305 | 360 | 524 |
| 1 | Commit | 832 | 6.34 | 347 | 213 | 328 |
| 1 | Both | 900 | 4.09 | 48 | 131 | 180 |
| 1 | Neither | 791 | 11.34 | 1096 | 360 | 721 |
| 16 | Neither | 928 | 4.50 | 5 | 18 | 25 |
| 16 | Both | 928 | 4.49 | 1 | 16 | 25 |

A second build capped the wait and let callers take the original path
on expiry, within the original request deadline. Early admission started
at stage entry as above. Late admission started immediately before the
generation install helper or the direct PUT build, after preconditions and
shard validation. It lasted through publication on success. Generation
released on leaving the attempt, and commit released on re-entering
preparation. A third build also admitted current-object DELETE just before
command construction. DELETE probes count the initial pending lookup
across all its attempts. The final column is the highest occupied DELETE
latency bucket in milliseconds.

| PGs | Admission | Cap (ms) | Completed | Probes per completion | PUT build conflicts | Foreground p99 | Overwrite p99 | DELETE probes | DELETE max |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Late PUT | 50 | 928 | 4.00 | 13 | 61 | 90 | 71 | 115 |
| 1 | Early PUT | 10 | 783 | 10.36 | 891 | 229 | 524 | 39 | 106 |
| 1 | Early PUT | 50 | 890 | 4.40 | 61 | 147 | 180 | 57 | 74 |
| 1 | Late PUT | 50 | 874 | 5.11 | 26 | 655 | 147 | 430 | 918 |
| 1 | Neither | – | 791 | 11.42 | 1121 | 229 | 590 | 42 | 82 |
| 1 | Late PUT | 10 | 904 | 4.97 | 123 | 123 | 328 | 106 | 115 |
| 1 | Late PUT | 50 | 890 | 5.09 | 19 | 180 | 180 | 356 | 918 |
| 16 | Late PUT | 50 | 928 | 4.55 | 3 | 18 | 25 | 16 | 12 |
| 1 | Late PUT and DELETE | 50 | 928 | 4.20 | 26 | 53 | 90 | 25 | 27 |
| 1 | Late PUT and DELETE | 50 | 928 | 4.06 | 24 | 49 | 98 | 21 | 49 |
| 1 | Late PUT and DELETE | 50 | 928 | 4.04 | 21 | 49 | 82 | 22 | 20 |
| 16 | Late PUT and DELETE | 50 | 928 | 4.50 | 2 | 18 | 25 | 15 | 12 |

Giving generation alone a turn shifted collisions onto commit. With
early admission at 10 ms, 792 of 1150 turns timed out and bypassed the
queue. With late PUT admission at 50 ms no caller bypassed it, yet two
runs pushed DELETE into the 918 ms bucket. In one of them 310 of 430
DELETE probes found an empty slot. Counting only occupied slots would
miss most of this wasted work.

There is also a separate cost without contention. In the 16-PG control,
664 of 667 probes inside the built-command install helper found no pending
command. Measure returning a pending contender or a candidate from one
primary call, retaining the transactional check at insertion. Reclaim and
lease probes are included in the totals, so a lower total alone cannot
establish an improvement in the write path.

All dispatched workflows succeeded. Shortfalls were busy generator slots.
The second whole-stage joint run shared the host with a diagnostic build.
These exploratory debug runs establish neither sustainable capacity nor
fairness across frontends.

#### Reclaim fairness for shared admission

Zero final outstanding depth in the first experiment described only
in-memory admission. Reopening the saved primary SQLite databases read-only
with their WALs showed the following durable backlog. Completions are the
collector's observed deltas over the foreground window. The first two
controls used the whole-stage diagnostic and the third used the capped
diagnostic, both with queueing disabled.

| One-PG trials | Durable segment roots at shutdown | Observed reclaim completions |
| --- | --- | --- |
| Controls | 428, 395, 442 | 143, 176, 132 |
| Late PUT and DELETE | 544, 563, 560 | 115, 97, 103 |

The three queued trials recorded 31, 28 and 27 observed reclaim errors.
Worker counters identified recovery retries with zero terminal failures.
The foreground-only queue allowed more writes while fewer reclaims
completed. A retryable outcome can still cost a PG its next worker turn.

**Acceptance criteria.** Compare identical completed overwrite rates and
counts on fresh datasets. Require continued reclaim progress during
writes, no regression in durable backlog or drain time at matched load,
and no terminal failures. Separately repeat the mixed burst, report missed
arrivals and DELETE latency, and require the durable backlog to drain after
writers stop. Record recovery retries separately. Sample each primary's
durable roots including the WAL, active workers and admitted work. Keep
both server processes alive until two consecutive quiet samples or the
declared timeout. Report remaining rows at timeout. Include a stalled
publisher, independent recovery and bounded waiter expiry in regression
tests. Repeat across frontends before drawing conclusions about distributed
fairness.

The 2026-12-29 matched replay used the one-PG setup above with two
12-second `put-get` schedules on separate prepared prefixes. Each used
12 slots and verified every GET. The clients offered 120 and 480 workflows
respectively. Every trial completed 600 overwrites at 50/s. Starting from
zero rows, a read-only connection counted `object_segments_reclaims`
roughly every 100 ms, at detection of both client exits and every 250 ms
thereafter for up to 120 s. These direct PUTs produced no multipart roots.
Drain time includes both quiet samples. Completions below use the worker
counter at client exit. SQLite and metrics samples are consecutive,
not atomic.

| Admission | Peak rows | Rows at exit | Completed reclaims at exit | Recovery retries | Drain (s) | Rows at end |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Diagnostic control | 69, 53 | 66, 53 | 534, 547 | 9, 9 | 67.1, 53.3 | 0, 0 |
| Diagnostic PUT and DELETE | 287, 275 | 287, 273 | 313, 327 | 35, 36 | >120, >120 | 167, 154 |
| Control without probe logging | 68, 77 | 66, 76 | 534, 524 | 9, 9 | 66.9, 76.5 | 0, 0 |
| Shared with reclaim | 3, 4, 25 | 0, 1, 21 | 600, 599, 579 | 0, 0, 0 | 0.51, 0.51, 21.2 | 0, 0, 0 |
| Shared with reclaim and refill | 2, 3, 2 | 0, 0, 0 | 600, 600, 600 | 0, 0, 0 | 0.51, 0.51, 0.51 | 0, 0, 0 |

The [shared queue](../guides/object-concurrency.md) covers the reclaim
probe and root publication separately. Under the original mixed burst
this stopped recovery retries, but the two runs still left 192 and 307
rows at client exit, with 74 and 188 left after 120 s. Discovery selected
one root per PG per pass and retried incomplete passes after one second.
The [bounded refill](../guides/s3-workload.md#verifying-interference)
lets a worker look up one successor when its backlogged PG empties.
It retains the normal two-root cap and periodic discovery fallback.

With refill, the mixed runs completed 925, 923 and 927 of 928 workflows.
Peaks were 132, 145 and 128 rows. All three had zero durable roots at
client exit and two quiet samples within 0.52 s. The highest DELETE
latency bucket across the runs was 37 ms. All shortfalls were busy slots.
There were no dispatched failures, terminal worker failures or recovery
retries in these three runs. The replay used temporary sampling scripts
and debug builds on a shared host. Some builds and idle drains overlapped
other runs. Treat these as local regression evidence only.

#### Write publication evidence

Complete this part of slice 8 before using slice 9 to certify capacity.
The default object-index payload repeats on overwrite. A final GET can
therefore miss a rejected write that published, a later overwrite that hid
it or two commits of the same retry.

[Client attempt recording](../guides/s3-workload.md#recording-mutation-attempts)
is available for scheduled trials. The launchers save a fresh run identity
and schedule before dispatch. All partitions number arrivals on the same
grid, including missed slots. Each dispatched mutation records its logical
ID, attempt number, object slot, response request ID and outcome. PUT
carries the ID in user metadata. GET and HEAD check the expected generation.
The collectors reject missing request IDs or inconsistent phase accounting.

A local debug replay on 2026-12-29 used one all-in-one server with 16 PGs
and two 64-object prefixes with 8 KiB objects. With recording enabled,
`foreground.json` completed all 320 actions (56 PUTs and 15 DELETEs) and
`overwrite.json` completed all 608 PUT-GET pairs. All 679 mutation records
reconciled. The last run saw four PG-capacity deferrals and no client
failures. Separately, three local generators each overwrote one one-byte
object. Phases of 13, zero and 17 arrivals produced global IDs numbered
0 through 29 exactly once. Independent HEAD requests confirmed final
sequences 27, 28 and 29. After reset, an explicit bucket policy denial
produced one failed PUT with a request ID and `AccessDenied`. These checks
exercise client evidence only.

The client currently makes one attempt. A restart begins a new run.
A lost report leaves the trial inconclusive. Before enabling retries or
resuming interrupted runs, persist the pending attempts, preserve the
logical ID, key and bytes across retries, and give each attempt a distinct
number. Keep the workload seed and logical sequence replayable across
matched trials.

The [standalone publication audit](../guides/s3-workload.md#auditing-standalone-publications)
now follows the applied [command log](../guides/metadata-command-stream.md)
on a dedicated single-node fixture. It compares logical PUT identities,
keys and outcomes against distinct committed commands and checks DELETE
counts per live key. It records a configurable post-client tail and
rejects gaps, including commands compacted before the reader saw them.
Compacted terminal receipts retain hashes and disposition but lack the
key and mutation metadata. A receipt alone cannot fill a gap.

On 2026-12-29 the same paired 16-PG debug fixture with a two-second
post-exit tail exposed six gaps at the original 125 ms scrape interval.
The reader saw 657 of 664 PUTs, so the run was inconclusive. A dedicated
reader waiting 2 ms between passes captured every dispatched mutation
during a concurrent test run, when the foreground burst missed four busy
slots and one late slot. Two further runs after the suite finished each
completed all 928 workflows. Both recorded 2,008 distinct commands without
gaps, including 664 PUTs and 15 DELETEs. Offline replay reproduced both
summaries. Checking each command checksum and log hash against the stopped
databases matched 472 and 263 retained rows respectively, with the
remaining 1,536 and 1,745 matching compacted terminal receipts. This
confirms the command positions. Only the live capture preserved all markers.

Offline replay now checks each checksum and recomputes the V1 log hash.
Both original runs still reconcile. Removing a checksum or changing a
hash together with the next row’s predecessor invalidated each copy.
A further run recorded 1,890 advances across 2,008 commands. The reader
checks the applied hash at each advance and replay checks these observations
again. The first two archives only contain the boundary watermarks.
These three unversioned captures cannot prove watermark completeness.
A format 1 replay recorded 1,864 numbered advances across 2,008 commands.
Removing all advances, or just the first, middle or last one, failed
the completeness check.

#### Standalone request correlation

The opt-in server build `test-publication-audit` binds the original S3
request ID when creating the bucket-write reservation. The durable
reservation proof follows the mutation through handoff. The decoder
extracts the request ID without emitting the reservation ID or owner token.
The [format 2 verifier](../guides/s3-workload.md#auditing-standalone-publications)
checks each committed PUT and DELETE against the client attempt as well
as checking logical mutations and counts. It uses the fixture's serial
ownership of each key to detect reordered operations. Unversioned and
format 1 archives retain their original, more limited evidence.

On 2026-12-29 the paired 16-PG debug fixture completed all 928 workflows.
The reader matched 664 PUTs and 15 DELETEs by request ID across 2,008
commands and 1,887 advances. After shutdown the decoder reproduced all
105 retained publication records, including the request IDs. The other
574 publications matched compacted receipt checksums and log hashes.
Separate three-PUT runs at 8 MiB and 9 MiB
matched all requests. The latter included three stream creations and six
segment appends. A control server without the feature published all three
test PUTs but failed request correlation as expected.

Two admission checks used one HTTP permit, two 8 MiB objects and a single
worker. The first PUT-GET succeeded. A throttled GET held the permit
across the second arrival five seconds into the run. The second PUT in
one trial and DELETE in the other returned `SlowDown`. Each trial recorded
one PUT commit for the first request and none for the rejected request
through a two-second post-client tail. The client reported failure in
both trials. Offline replay reproduced all six results and rejected
duplicated or swapped DELETE request IDs and reassignment to a rejected
request. Some checks overlapped local builds or tests. These are
correctness observations only.

The same two admission checks repeated with a single key after the suite
finished. The first PUT succeeded and the second mutation targeted that
same key. After each `SlowDown` and the two-second observation tail, an
independent GET returned the first PUT's mutation marker and all 8 MiB
matched the seeded bytes. This checks rejection at HTTP admission.
It does not exercise a write that reached metadata recovery.

#### Direct PUT recovery handoff

On 2026-12-29 three [forced handoff trials](../guides/s3-workload.md#forcing-a-direct-put-recovery-handoff)
on fresh standalone 16-PG debug fixtures each returned `InternalError`.
The diagnostic injected uncertainty before foreground apply and expired
the request work budget with the command already pending. In each trial
the authorized worker applied the command once. Both events matched the
durable PUT by original S3 request ID, epoch, PG, index and checksum.
After the two-second tail an independent GET returned the attempted
generation marker and all 8192 expected bytes. Offline replay reproduced
`failed_put_published` and `unresolved_put` in all three runs. A control
targeting a different key succeeded with one publication and no handoff.
Decoding the four retained commands after shutdown confirmed the evidence.

Three fresh trials with mutation run IDs in the timeline reproduced
the same outcome. Replay accepted each trial's own evidence and rejected
all six cross-trial timeline substitutions despite identical publication
totals and verdicts. Earlier timelines lack this binding and cannot pass
the current handoff checker.

This establishes that the audit catches a committed mutation despite a
failed response under injected uncertainty. These trials overlapped local
builds. They do not measure the frequency of this failure under load or
establish whether the response preceded publication. The replicated
storage regression independently checks that each of three replicas
retains one publication with the originating request ID after handoff.

#### Post-rejection generation checks

[Format 3](../guides/s3-workload.md#auditing-standalone-publications)
keeps recording publications while an independent client reads every key
whose PUT or DELETE returned `SlowDown`. It checks the prior state after
the configured tail. Replay requires the observed generation and verified
payload length or confirmed absence, including the case where a PUT
attempted to refill a deleted slot.

On 2026-12-29 the standalone 16-PG debug fixture used one HTTP permit, one
worker and a single 8 MiB dataset object. A throttled GET held the permit
across the second arrival at five seconds. Holding it for six seconds
allowed the queued PUT to succeed after a 2.8-second admission wait.
Holding it for fourteen seconds produced four rejection cases. An
eight-second tail let the permit clear before the verification GET.

| Earlier state | Rejected mutation | Verified after rejection | Committed PUTs / DELETEs |
| --- | --- | --- | --- |
| Successful PUT | PUT | Prior marker and bytes | 1 / 0 |
| Successful PUT | DELETE | Prior marker and bytes | 1 / 0 |
| Untouched seed | PUT | Untagged seeded bytes | 0 / 0 |
| Successful DELETE | PUT | `NoSuchKey` | 0 / 1 |

Each trial retained the failed client exit. All four histories were
complete over the observed window with no publication by a rejected
request. Separate S3 GETs confirmed the outcomes. Replay rejected
missing reads, swapped trial evidence and incorrect markers. These
experiments overlapped local builds or tests and exercised HTTP admission
only. They provide no sustainable rate estimate.

Two additional checks exercised failures during verification. Restarting
the server on the same databases before the verification GET invalidated
the audit despite a matching generation and payload. In a separate
eight-key probe the first GET found a corrupt body. Pausing the test
server then triggered a shortened three-second batch deadline. Replay
retained both `rejected_payload_mismatch` and `incomplete_rejection_reads`.

#### Standalone publication recovery

[Format 4](../guides/s3-workload.md#checking-standalone-publication-recovery)
requires an idle standalone runtime and stable PG observations. It looks
for pending commands, bucket write reservations, generation reservations
and streams. It checks HTTP activity and recovery flights across the
frontend pool and confirms the same applied positions around the
verification GETs. The post-client tail is now a minimum. The audit
continues recording while it waits for recovery, with a separate timeout.

On 2026-12-29 all four rejection trials above repeated with a one-second
tail. The first recovery probe in each found the throttled GET active.
The additional wait took 4.51, 4.99, 4.46 and 4.50 seconds respectively.
The four generation checks and command counts reproduced. These waits
measure the remaining HTTP activity in the fixture. The forced direct PUT
handoff reached idle by the first probe after a two-second tail and
still reported the published `InternalError` attempt.

A control limited the additional wait to one second. The audit reported
`recovery_timeout` even though a subsequent GET verified the expected
generation. Offline replay reproduced all six outcomes. After shutdown
the decoder confirmed the five retained publications. Tests also covered
database changes during a probe, missing PGs and delayed retirement of
a recovery flight. These local debug runs overlapped builds or tests.

On 2026-12-30 the collector and replay started charging the delay before
the first probe to the recovery budget. Repeating the four rejection
trials gave waits of 4.75, 4.97, 4.81 and 4.81 seconds from tail expiry.
Replay rejected all four copies stripped of first-probe PG and runtime
evidence. The timeout and forced handoff controls retained their findings.
With a 60-second sampling interval, a 65-second trial completed all 13
PUTs. The first probe began 0.764 ms after the one-second tail and
finished within the one-second budget. Shifting the probe and subsequent
observations ten seconds later in a copy produced `recovery_timeout`.

**Replicated publication collection implemented through a fixed tail.**
The [multihost audit](../guides/s3-workload.md#auditing-replicated-publications)
requires a dedicated static deployment. Every storage host records its
own chain, including hosts without a generator. Freeze serving routes
and matching applied anchors in the launch before dispatch. Check each
command against the exact acting set for its PG, compare decoded
projections and collapse matching copies by epoch, PG and log index.
Require the same routes, processes and matching actor heads at close.
A reader gap, changed map or missing replica blocks a clean audit.
Check every conflicting projection against the surviving client reports.
On client loss, close all reachable histories and retain identifiable
violations alongside the incomplete audit verdict.

Debug trials on grey1–3 used 16 PGs, EC 1+1, the 96-object dataset,
`distributed.json` and two seconds of observation after all clients
returned. Both trials completed all 320 arrivals without errors or
misses. Each recorded 56 PUTs, 15 DELETEs and 56 generation reservations.

| Generators | Reclaim commands | Distinct commands | Replica copies | Gaps |
| --- | ---: | ---: | ---: | ---: |
| 1 | 58 | 185 | 370 | 0 |
| 3 | 60 | 187 | 374 | 0 |

Offline replay reproduced both summaries. Removing a host, duplicating
another host, dropping a checksum, changing the closing epoch or swapping
in the other trial's file failed verification at each of the three
positions in both runs. Neither trial exercised rejection.

#### Replicated recovery and generation checks

[Multihost audit version 2](../guides/s3-workload.md#checking-replicated-publication-recovery)
keeps every reader running through recovery and verification GETs.
Each host checks its own frontend and every local metadata database.
Version 2 records receipt of the recovery request in `exited_ns` after
client collection. Its reported wait excludes report and message delays.
These results cannot certify the [replicated exit deadline](#replicated-recovery-deadline).
The coordinator waits for all recovery probes before starting reads,
then waits for all read batches before requesting confirmation. Each
host echoes the preceding phase's completion times in host order.
Replay checks these acknowledgements, the local time bounds, the original
process identities and unchanged database versions across the reads.
Each replica retains probe and GET observations independently of log
closure. A missing final watermark prevents confirmation while preserving
identifiable generation and payload failures.

On 2026-12-30 two dedicated debug deployments on grey1–3 used 16 PGs,
EC 1+1, loopback S3 listeners and TLS peers. On the first deployment,
three generators completed all 320 mixed arrivals. The audit recorded
188 distinct commands, 376 copies, 56 PUTs, 15 DELETEs and no gaps.
All three first probes found idle state after the two-second tail.

**Original finding on grey1.** A separate single-generator plan used 96
seeded 8 KiB objects, concurrency 96 and 480 PUT-GET arrivals over 1.6
seconds. It missed 383 arrivals. Of the 97 dispatched, 96 succeeded
and one PUT returned `SlowDown`. Both copies of each of the 288 commands
agreed. The rejected PUT had no publication and a fresh GET verified
the seeded object. There were no other request failures.

Grey1 nevertheless **failed recovery**. Its first busy probe, last
probe and confirmation showed one recovery registry entry, zero HTTP
activity and no pending slots, write reservations, generation reservations
or streams. The 12-second budget expired after 210 probes. A separate
scrape still showed one entry 70 seconds after client exit. Both peers
were idle. The frontend trace showed `drain_awaiting_authorized_recovery`
for a generation reservation at epoch 11, PG 1, index 63. Both actors
applied that position and advanced to 78. The waiting request succeeded
and was distinct from the rejected PUT. The original gauge reported registry
size without the keys. It cannot identify which entry remained.

On the second deployment, a throttled 8 MiB GET occupied grey1's sole
HTTP permit. Each target request returned `SlowDown`. With a one-second
tail and 15-second recovery budget, the first probe observed the active
GET in all four cases. The other hosts were idle. Each rejection had
zero publications and the verification GET matched the expected state.

| Rejected operation | State verified | Additional wait on grey1 |
| --- | --- | ---: |
| PUT over seeded object | Seeded bytes, no marker | 5.02 s |
| DELETE of seeded object | Seeded bytes, no marker | 5.68 s |
| PUT after successful DELETE | Absent | 4.59 s |
| PUT after successful overwrite | Earlier PUT marker and bytes | 4.64 s |

A one-second recovery budget retained `recovery_timeout` even though
the subsequent GET verified the seeded object. All controls returned
nonzero client exits as expected. Replaying the archives reproduced
the outcomes, including both timeout controls and both seeded PUT waits.

A deterministic two-frontend test reproduced a matching leak. A generation
waiter observed a handoff, slept and retried allocation after a peer
cleared the slot. The write succeeded with one local entry left behind.
The waiter now retains the command and uses the existing bounded recovery
wait to verify application across the acting set. The test observes the
handoff after peer completion and an empty registry after the waiter resumes.

**Follow-up on 2026-12-30.** With the waiter fix and sampled registry
positions, a fresh deployment completed all 320 mixed arrivals but timed
out on grey2 (one entry) and grey3 (two). The sampled tips were epoch 11,
PG 3 index 25 and PG 11 index 18 respectively. Both were idle, awaiting
authorized recovery with handoff requested. Peer traces showed applied
`CommitDirectPutObject` commands at both positions. The audit agreed on
187 commands and 374 copies. Pressure preflight rejected the busy cluster.

A cleared slot disappears from recovery discovery. Without a request
waiter, the frontend still needs a way to observe peer completion. The
runtime recovery dispatcher now gives one spare worker a read-only
observation after scheduling authorized work. It queues tip keys once
per pass, spaces passes at least a second apart and uses the existing
waiter proof with a one-second inspection deadline. The original grey1
entry remains unidentified.

With both fixes on a fresh grey1–3 deployment, three mixed runs and
three single-generator pressure runs reached idle on all hosts on the
first probe after the two-second tail. Offline replay confirmed zero
publication gaps in all six runs. The mixed runs used the original
10-second recovery budget and pressure used 12 seconds. Pressure trials
used the same 96 seeded objects and a reset between trials.

| Trial | Successful actions | SlowDown | Missed | Distinct commands |
| --- | ---: | ---: | ---: | ---: |
| Mixed 1 | 320 | 0 | 0 | 186 |
| Pressure 1 | 100 | 2 | 378 | 303 |
| Pressure 2 | 100 | 0 | 380 | 300 |
| Pressure 3 | 103 | 0 | 377 | 309 |
| Mixed 2 | 320 | 0 | 0 | 187 |
| Mixed 3 | 320 | 0 | 0 | 187 |

Pressure 1 rejected one PUT and one GET. The rejected PUT had no
publication and its verification read passed. All pressure runs failed
the foreground schedule. The deterministic tests cover retirement with
and without a live waiter. The repeat runs establish observed recovery
under load, without proving which timing occurred on any particular run.

Subsequent review identified two more retirement cases. If a peer completes
before the observer advances its epoch, the observer reconstructs the
command's active route from PG history for read-only inspection. It cannot
drive recovery through that observation. Once the original slot has cleared
or changed, retirement requires matching application hashes or exact durable
abandonment evidence on every original actor. Missing history, inconclusive
evidence and inspection errors leave the handoff intact for retry. The
regressions cover epoch advance, partial abandonment, a retained slot and
both empty and replaced slots. An applied cleanup for an abandoned PUT
still resolves the original PUT as abandoned.

Historical observation also covers replacement by a newer epoch, even
when the PG and log index are reused. The observer compares the original
command against the slot without requiring matching slot and route epochs.
Only the match bit crosses the wire. A nonmatch triggers the same terminal
checks on the original acting set. The replacement remains untouched.
Ordinary slot reads retain their epoch checks. This requires
[storage RPC v44](../guides/storage-format-ledger.md#historical-handoff-inspection).

These checks assume exclusive use and cannot rule out future work or
certify background reclaim drain. Controlled evidence
tests distinguish a rejected attempt followed by a successful retry
from publication by the rejected attempt. The generator still sends
a single attempt.

Independently audit the [durable publication history](../guides/metadata-command-stream.md)
from before the first attempt through recovery and reconciliation. Cover
superseded writes and deletes. Count distinct committed mutations, collapsing
replica observations and replays of the same commit. Preserve separate
commits even when the logical ID and bytes match. Correlate each publication
with its originating attempt so a later successful retry cannot conceal a
publication by a rejected attempt. Check the following invariants.

- Every capacity-rejected attempt produced zero publications, including late
  publication during recovery. A logical write rejected on every attempt
  left the previous generation intact in the single-writer fixture.
- A successful logical PUT published exactly once. A second commit, even
  with identical bytes, fails correctness. Apply operation-specific rules
  for valid no-ops such as deleting an absent key.
- Missing history, unresolved attempts or incomplete correlation prevent a
  capacity pass. Preserve any observed correctness failure independently.

Test an overwrite that publishes despite rejection and is then overwritten,
a rejected attempt followed by one legitimate commit, duplicate commits
across retries, repeated observations of one commit and a gap in the audit.
Require the verifier to distinguish all five cases on unversioned buckets.

#### Release audit cost

The [matched release comparison](../guides/s3-workload.md#measuring-publication-audit-cost)
on 2026-12-30 used `a349a94c` with per-PG CLI diagnostics enabled on the
audit build, Rust 1.99.1 and the same release client throughout. Both
deployments used grey1–3, loopback S3, 16 PGs, EC 1+1 and the same 96
seeded 8 KiB objects. Twelve workers shared a fixed global schedule.
Every trial reset the dataset and verified every successful GET.
After five seconds of mixed warmup, each profile ran at 20 actions/s
for five seconds. Write-heavy demand then rose to 60/s for ten seconds
before seven seconds without arrivals. Each deployment ran its two
conditions in both orders.

All 20/s phases completed every arrival successfully. Across the eight
trials, action p99 ranged from 61–74 ms for read-heavy, 61–82 ms for
mixed and 61–82 ms for write-heavy. The table shows both repeats at
60/s. Misses count undispatched arrivals. Each SlowDown was a PUT
response. There were no other request errors.

| Release condition | Misses out of 600 | SlowDown | Action p99 (ms) | Agent and decoder CPU (ms/s) |
| --- | ---: | ---: | ---: | ---: |
| Plain | 24 / 21 | 0 / 1 | 590 / 524 | 4.3 / 4.2 |
| Plain with client recording | 51 / 0 | 0 / 0 | 655 / 147 | 4.1 / 4.2 |
| Request binding and client recording | 0 / 25 | 0 / 1 | 115 / 590 | 4.3 / 4.0 |
| Binding, recording and live reader | 0 / 0 | 0 / 0 | 106 / 147 | 461.5 / 460.0 |

The two rejections occurred without history capture, so their publication
outcomes are unknown. All hosts ended each trial with two zero-root samples.
That only establishes the observed durable root counts. Aggregate generator
CPU ranged from 0.752 to 0.779 seconds per trial. Even on the same build
with identical flags, the pressure phase could complete every arrival in
one run and miss 51 in another. There is too much variation to attribute
a change in throughput or latency to the reader.

With the reader enabled, the three Python agents together consumed
450 ms of CPU per wall second in both 60/s phases. Their decoder children
added 11 and 10 ms/s. With no arrivals the agents still consumed 547
and 526 ms/s. This is consistent with scanning every PG again after
each 2 ms wait. Each host had 16 logical CPUs. A small fraction of
aggregate CPU can still compete for SQLite access and cache space.

Both audited runs reconciled 523 PUTs and 99 DELETEs without gaps.
The reader captured 1,671 and 1,673 distinct commands in 3,342 and
3,346 replica copies. The three saved replica files together used
about 1.1 MiB per run. These counts include superseded mutations.

Keep the capacity gate closed. The release audit used a fixed two-second
tail. It cannot establish recovery or verify rejected generations.
[Slice 8b](#slice-8b-release-recovery-evidence) now collects recovery
gauges on the release fixture with the debug HTTP guard intact. Repeat
matched controls at the boundary and report audited capacity separately.
Do not extrapolate a latency correction from these short runs.

### Slice 8a. Private frontend metrics

Implement the [first production observability slice](production-observability-plan.md#first-implementation)
once for operators and the workload harness. Keep the [original security
fixes](../guides/security-findings-inventory.md#local-debug-endpoints).
No release workload may enable debug HTTP. The fixed-tail audit CLI can
continue to supply test-only placement evidence.

- The [in-process snapshot](production-observability-plan.md#first-implementation)
  exposes the 16 gauges required by [the recovery verifier](../scripts/_workload_recovery.py).
  Tests cover method classes, cancellation, timeout, permit lifetime and
  saturation without debug HTTP. A held route publication, recovery
  registry or admission class makes the snapshot unavailable. Test
  retry within the original recovery deadline when wiring the collector.
  Each listener requires a shared route-admission domain. The
  [controlled PUT test](../crates/server-http/src/http/serve/tests/operational_metrics.rs)
  uses two independent listeners with two workers each. The observed
  flight maxima follow `[0,0] → [1,0] → [1,1] → [0,1] → [0,0]` as one
  command per runtime pauses before apply and then commits. No command
  sample is required for an idle verdict.
- Both [launchers](../guides/s3-workload.md#private-metrics-on-workload-hosts)
  can provision distinct socket paths. The local launcher validates reused
  directories without changing permissions. The multihost manifest records
  the host and process mapping. `--max-inflight` sets the S3 admission limit
  independently of debug HTTP.
- The [private listener](../guides/configuration.md#private-frontend-metrics)
  remains disabled by default. On 2026-12-30 an ordinary release deployment
  on grey1–3 used loopback S3, TLS peers, 16 PGs and one admission permit
  per frontend. On every host the socket showed one active GET and one
  waiting HEAD, then zero occupancy. Four stalled diagnostics clients
  occupied the four slots for about two seconds while S3 still responded.
  Each host returned all 16 gauges and the S3 listener did not serve
  `/v1/metrics`. This was a protocol smoke test, not a capacity measurement.

The [release acceptance check](../guides/s3-workload.md#checking-the-private-metrics-listener)
passed for both builds on 2026-12-30. In a separate standalone run, each
binary accepted 64 signed object PUTs while a client continuously opened
fresh connections to the private socket. The ordinary release showed
nonzero recovery flights in 1,076 of 13,425 successful scrapes. The
publication-audit build showed them in 996 of 11,679. Both returned to
all-zero gauges. Scrapes can observe the same flight many times.

A fresh deployment of `73859aba` on grey1–3 used the same 16-PG setup.
Ten fresh reads per host returned all 16 idle gauges before and again
after stopping all three control and storage services on the cluster
and waiting five seconds. The frontend PIDs and process start ticks were
unchanged. An isolated frontend can therefore report zero. Require
independent durable evidence and bind probes to the socket mapping and
process identity before drawing recovery conclusions.

### Slice 8b. Release recovery evidence

Switch the local and multihost recovery probes to a fresh local socket
read within each SQLite change-counter bracket. Keep the publication
reader active through the minimum tail, recovery, rejection GETs and final
history snapshot. Preserve the cross-host barriers and the standalone
deadline measured from observed client exit plus the minimum tail and
recovery budget. For replicated trials implement the [common deadline](#replicated-recovery-deadline)
below. Never fall back to the debug HTTP listener or a cached sample.

The [standalone collector](../scripts/collect-workload) also scrapes debug
metrics for periodic sampling and preflight. Give it an explicit release
mode that declares the available gauges and checks setup using independent
storage evidence. Mark unavailable worker measurements incomplete. Preserve
the existing debug experiments separately. The [remote agent](../scripts/_workload_remote.py)
must resolve its local socket independently of the S3 URL.

1. Version the evidence. Bind each probe to the expected host, process
   instance, socket and schema. Retain probe times, failures and complete
   busy and idle observations. Reject substitution or restart even when
   the database files survive. Missing, late, malformed or incomplete
   responses cannot prove idle. Replay legacy trials with their original
   limits. Neither fixed-tail evidence nor the version 2 receipt-based
   deadline qualifies for capacity.
2. Exercise a held flight, queued request, deadline expiry and late
   publication. Repeat the [rejected-generation controls](#replicated-recovery-and-generation-checks)
   on release binaries with controlled admission. Verify seeded bytes,
   absence and prior overwrites as applicable. Retain observed corruption
   and rejected publications even if a later probe or log scan fails.
3. Extend the [matched experiment](#release-audit-cost) on grey1–3. Compare
   metrics disabled, enabled without a scraper and enabled with a fixed
   scrape cadence on the same ordinary release build. Then hold recording
   and request binding fixed on the audit build and compare reader off,
   fixed tail and complete recovery checks. Reverse order across repeats,
   reset identical keys, match initial debt and retain the same background
   sampling. Include idle, all three 20/s profiles and 60/s write pressure.
4. Separate foreground costs from recovery duration. Report per-role and
   collector CPU, scrape frequency, latency and failures, missed demand,
   successful throughput, request latency, SlowDown, other errors and
   durable debt. Measure the idle polling cost too. Verify sample continuity
   and replay every trial. Keep raw outcomes per repeat when variance
   prevents a useful estimate.

Only the fully verified runs can contribute correctness evidence. Require
all frontends idle, complete replica histories and successful generation
checks within their budgets. A known violation fails the trial even with
partial evidence. An unresolved result cannot pass. Frontend idle does
not prove maintenance drain. Retain the [slice 8 worker requirements](#slice-8-worker-debt-and-admission-instrumentation),
including per-generation eligibility, retry attribution and replica
deduplication, before making sustainability claims.

#### Standalone release checks on 2026-12-30

[Format 6](../guides/s3-workload.md#checking-standalone-publication-recovery)
binds each socket read to a capture, host, boot, server process, socket
identity and schema. Replay checks the recorded launch budget and the
ordering of every recovery attempt inside its SQLite bracket. It also
checks the observed client exit against periodic activity and the final
scrape against the start of recovery. The collector streams numbered
attempts and records the expected count at close. A failed
final log scan leaves the recovery and rejection observations available
for independent checks.

The loopback TLS fixture used the release servers from `73859aba` and
client tools from `bb393a85`. Both ordinary and audit builds completed the
paired foreground and overwrite schedules with clean client exits and
timeline checks. The format 6 audit reconciled 2,008 commands and 1,358 watermarks,
including 664 PUTs and 15 DELETEs, with no gaps. The first probe after
the two-second tail was idle.

With one admission permit, a throttled GET kept the frontend busy.
Four deliberate SlowDown trials reached idle after 4.96–5.00 seconds of
waiting. Verification GETs confirmed the seeded generation, absence after
DELETE, and the prior overwrite after either a rejected PUT or a rejected
DELETE. A fifth trial with a one-second budget failed recovery as expected
and still verified the prior generation. Each rejection client exited
unsuccessfully. All six format 6 summaries and all six earlier format 5
summaries reproduced exactly on replay. Moving the paired closing window
five seconds earlier invalidated both versions. Dropping a numbered probe
invalidated recovery while preserving the verified generation.

These controls exercise frontend activity and timeout handling. The
[held recovery trials](#held-recovery-and-late-publication) extend this
coverage to late application and queued work. Worker debt evidence remains
open.

#### Replicated recovery deadline

Use the **last observed generator exit** across the planned generators
as the common origin. Each agent timestamps its child termination locally
with a monotonic clock as soon as it observes exit, before parsing, encoding
or transmitting the report. Bind this event to the launch, generator and
host. Record it independently of report delivery. Include all generator
exits, even nonzero ones. Hosts without generators use the same origin.
Missing exit evidence prevents a pass. Still finalize reachable histories
and retain identifiable violations.

Let `E` be the latest exit, `T` the minimum tail and `B` the recovery
budget. Every host must start its credited probe at or after `E + T`
and complete an idle observation by `E + T + B`. Sleep only for the
remaining tail. Report transfer, coordinator scheduling, command delivery
and the first probe all consume elapsed time. A late command grants no
extension. Keep subsequent verification GETs and confirmation under their
own bounds. They cannot rescue a missed idle deadline.

- Capture clock exchanges for **all** agents, including when ordinary
  host sampling is off. Retain coordinator monotonic send and receive
  times around each remote monotonic reading before and after the trial.
  Bound offset uncertainty and drift over the intervening period. Reject
  clock discontinuities or unbounded mappings. Never subtract raw
  monotonic timestamps from different machines.
- Persist the raw exchanges, timing policy, per-generator exit records,
  report receipt times, recovery send and receipt times, probe start and
  completion times and host acknowledgements with the versioned evidence.
  Replay must derive the same bounds independently. Map exits to intervals
  on the coordinator clock. The maxima of their lower and upper bounds
  give `E_low` and `E_high`. For a pass, each probe's earliest possible
  start must be at least `E_high + T` and its latest possible idle finish
  at most `E_low + T + B`. A definite overrun fails. Ambiguity prevents
  a pass. Never substitute message receipt for a missing exit.
- Add deterministic collector and replay regressions. With exits at 1 s
  and 3 s, a 2 s tail and 1 s budget, all hosts share the window from
  5 s through 6 s at zero skew. Delay a report until 7 s, then separately
  delay only the recovery command to a host without a generator until 7 s.
  Immediate idle on receipt must time out in both cases. Also cover a
  delayed report arriving during the tail, completion exactly at 6 s,
  uncertain clock bounds straddling 6 s, a missing exit and a forged
  receipt-based origin. Check that late evidence survives the timeout.

#### Replicated release checks on 2026-12-30

[Audit versions 3 and 4](../guides/s3-workload.md#checking-replicated-publication-recovery)
implement the common deadline and stream each host's numbered private
socket probes. The launch fixes the timing policy and opening clocks.
The verifier checks each generator's exit against its host's record, maps
the exits independently and checks all host windows and acknowledgements.
The current policy allows 1,100 ppm relative clock drift and a maximum
20 ms selected round trip. These are experiment assumptions. The closing
exchange checks consistency but cannot exclude every transient clock change.

Version 4 records the wall and monotonic launch clocks and the chosen
lead. Each exit must allow time for the scheduled start and the reported
execution duration, even if a different generator determines the deadline.
The coordinator records verification sends, reply receipts and confirmation
sends. Replay checks both barriers against every host's mapped intervals.
For version 3, replay uses the minimum one-second launch lead and bounds
the second barrier using the recorded read and confirmation windows.

Grey1–3 ran the release audit server from `73859aba` and workload tools
from `bb393a85`, with 16 PGs, EC 1+1, loopback frontends, one admission
permit each and no debug HTTP. A separate 192-object prefix initialized
the PG epochs. Two generators ran 12 PUT-GET workflows over four seconds
with a two-second minimum tail. Grey3 ran only the observer and reader.
Each trial completed all workflows and recorded 36 commands, 72 replica
copies and no gaps. Delays were injected in the coordinator's SSH client.

| Trial | Budget | Grey1 | Grey2 | Grey3 |
| --- | ---: | --- | --- | --- |
| No periodic host sampling | 10 s | Idle | Idle | Idle |
| Periodic host sampling | 5 s | Idle | Idle | Idle |
| Delay one report 1 s | 1 s | Idle | Idle | Idle |
| Delay one report 4 s | 1 s | Timeout | Timeout | Timeout |
| Delay grey3 command 4 s | 1 s | Idle | Idle | Timeout |

In five single-generator trials a throttled GET occupied grey1's permit.
With 20 seconds available, four deliberate SlowDown trials waited
3.93–4.05 seconds after the tail. GETs verified seeded bytes after a
rejected PUT, absence after DELETE, a prior overwrite after a rejected
PUT and seeded bytes after a rejected DELETE. With one second available,
the last probe's bounds overlapped the deadline. Recovery was uncertain
and the subsequent GET still verified the seeded object. All five clients
exited nonzero as expected. All ten publication summaries replayed exactly.
These trials establish timing and rejection behaviour on the fixture.
They do not measure sustainable capacity.

The version 4 rerun used the same release binaries. The first launch
stopped before dispatch when 11.1 ms of wall clock spread exceeded the
10 ms default. With a 25 ms launch tolerance, the paired trial completed
12 workflows and the deliberate PUT rejection verified the prior overwrite.
The recovery clock policy was unchanged. Both summaries reproduced on
replay. Moving the earlier generator's exit to 1 ms after its opening
exchange, delaying a recovery acknowledgement past the GET or delaying
a verification reply past a confirmation request invalidated the audit.

#### Private metrics and recovery cost

On 2026-12-31 the [matched trials](../guides/s3-workload.md#measuring-private-metrics-and-recovery-cost)
used grey1–3 with 16 PGs, EC 1+1, loopback frontends and no debug HTTP.
We reused release servers from `73859aba` and client tools from `bb393a85`.
Three generators shared 12 workers and reset the same 96 objects of 8 KiB
before each run. All four deployments used the default admission limit
of 32 requests per frontend. To verify this after shutdown we reconstructed
the manifests using the launcher and checked their SHA-256 hashes against
all twelve launches and summaries. Replay used copies with the verified
setting added. The launch tolerance was 25 ms. Each run included six
idle seconds, warmup, three five-second profiles at 20/s, ten seconds of
write-heavy pressure at 60/s and seven seconds of drain.

The ordinary release ran with the socket disabled, enabled without requests
or scraped once per second per host. Disabled repeats required fresh
deployments. The audit release kept scraping and mutation binding enabled
throughout. Bound had no reader, fixed captured through a two-second tail
and recovery added a 30-second recovery budget and rejection checks.
The second set reversed the order within each build.

The [replay](../scripts/_workload_metrics_cost.py) reports CPU in milliseconds
per second summed across hosts. The first column of measurements covers
the idle phase. The remaining columns cover the write-heavy phase at 60/s.

| Trial | Idle observer | Observer | Decoder | Frontend | Storage | Control |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| disabled-1 | 4.2 | 4.1 | 0.0 | 611 | 1196 | 452 |
| enabled-1 | 4.9 | 4.7 | 0.0 | 615 | 1195 | 482 |
| scrape-1 | 6.3 | 5.7 | 0.0 | 568 | 1106 | 467 |
| scrape-2 | 5.9 | 5.8 | 0.0 | 603 | 1186 | 453 |
| enabled-2 | 5.1 | 4.6 | 0.0 | 589 | 1156 | 454 |
| disabled-2 | 4.3 | 4.3 | 0.0 | 608 | 1195 | 462 |
| bound-1 | 6.2 | 5.7 | 0.0 | 557 | 1087 | 473 |
| fixed-1 | 554.7 | 465.9 | 10.0 | 565 | 1107 | 417 |
| recovery-1 | 574.2 | 470.9 | 8.7 | 570 | 1110 | 452 |
| recovery-2 | 564.2 | 494.1 | 7.5 | 506 | 979 | 436 |
| fixed-2 | 610.3 | 465.0 | 11.2 | 591 | 1151 | 449 |
| bound-2 | 6.7 | 5.8 | 0.0 | 575 | 1137 | 460 |

With the publication reader running, the Python agents used 555–610 ms/s
even at idle. The fixed-tail and recovery runs had similar observer costs
under pressure. The expensive part was continuous polling of the PG logs.
The ordinary release observer used 4–7 ms/s across all three hosts at idle
with or without scraping.

Each pressure phase scheduled 600 actions. Success/s counts successful
completions within its ten one-second bins. Four trials included one
completion from the preceding phase. Two or three actions in every trial
finished during drain. Misses, errors and latency follow the scheduled
arrivals. Both p99s are histogram upper
bounds rounded to milliseconds. Roots shows the highest sampled count on
one host. A single reclaim may be visible on several replicas.

| Trial | Missed | SlowDown | Success/s | PUT p99 | Action p99 | Roots |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| disabled-1 | 0 | 0 | 59.8 | 123 | 115 | 4 |
| enabled-1 | 0 | 0 | 59.9 | 147 | 131 | 4 |
| scrape-1 | 30 | 2 | 56.6 | 721 | 721 | 4 |
| scrape-2 | 0 | 0 | 59.8 | 115 | 115 | 3 |
| enabled-2 | 26 | 1 | 57.1 | 655 | 590 | 9 |
| disabled-2 | 0 | 0 | 59.8 | 115 | 106 | 3 |
| bound-1 | 70 | 0 | 52.8 | 655 | 655 | 5 |
| fixed-1 | 26 | 0 | 57.2 | 655 | 590 | 4 |
| recovery-1 | 44 | 0 | 55.4 | 590 | 590 | 5 |
| recovery-2 | 112 | 2 | 48.4 | 1180 | 1049 | 4 |
| fixed-2 | 21 | 0 | 57.8 | 590 | 590 | 3 |
| bound-2 | 22 | 0 | 57.6 | 590 | 590 | 2 |

All 1,008 in-window periodic scrapes succeeded at approximately 1 Hz per
host. Pooled median latency was 0.68 ms and p99 was 1.18 ms. Aggregate
generator CPU ranged from 0.719 to 0.774 seconds per run. All 12 trials
completed every 20/s arrival. Action p99 ranged from 61–74 ms for reads,
66–147 ms for mixed traffic and 66–590 ms for write-heavy traffic.

The only request failures were five PUT SlowDown responses at 60/s.
Both disabled repeats completed every arrival. The enabled and scraped
modes each did so once, in opposite repeats. This variation and the
different deployments prevent a reliable throughput estimate for the
cost of enabling or scraping the socket. Every host had zero sampled
reclaim roots during idle and in the last two drain observations after
completion. These short trials cannot establish sustainable capacity.

The four reader trials reconciled 6,264 commands in 12,528 replica
copies with no gaps. Both recovery trials reached idle on the first
probe on all three hosts, 2.33–3.05 ms after each host's conservative
tail boundary. The second trial had two PUT SlowDown responses.
Neither rejected PUT appeared in the log. Both verification GETs confirmed
the expected state. The other modes lack the evidence to certify recovery.

#### Held recovery and late publication

On 2026-12-31 five fresh standalone [release handoff trials](../guides/s3-workload.md#holding-recovery-through-the-release-audit)
used the test-only handoff build, 16 PGs, one admission permit, a private
metrics socket and a two-second minimum tail. Each trial injected an
unconfirmed direct PUT and expired its foreground work budget. Each PUT
returned InternalError. All five format 6 audits found exactly one matching
publication with no log gaps. Independent GETs verified the attempted
generation and all 8,192 bytes. Every workload failed with
`failed_put_published` and `unresolved_put`, as required.

| Control | Trials | Probes per run | Time to idle after tail |
| --- | ---: | ---: | ---: |
| Forced handoff without hold | 1 | 1 | 2 ms |
| Six-second hold before authorized apply | 1 | 39 | 1.99 s |
| Same hold plus a GET and queued HEAD | 3 | 79 | 4.05–4.09 s |

In all four held trials the first probe after client exit and the tail
found one flight, no HTTP occupancy and a pending slot at the exact
predecessor of the PUT. This establishes application after the failed
response. In each queued trial a HEAD waited behind a throttled GET both
before apply and at probe 40, when all flights and recovery roots were
clear and the applied positions matched the closing history. Recovery
waited for HTTP activity to clear too.

The delay and exhausted budget were deliberate faults. These trials
establish that the audit detects late publication and preserves the
failure even after recovery. They do not estimate how often the outcome
occurs in ordinary service. Keep the test-only delay out of capacity runs.

### Slice 9. Sustainable capacity curves

Require [release recovery evidence](#slice-8b-release-recovery-evidence)
and the [slice 8 publication checks](#write-publication-evidence) for
every mutation in a capacity trial. Start with read-heavy, mixed and
write-heavy traffic on the release fixture.
Repeat the 20/s controls and 60/s write pressure case. Refine the rates
between passing and failing points in both directions, including below 20/s
if necessary. Use independent trials with equivalent starting debt. Hold
near-boundary rates for 15–30 minutes initially, extending through multiple
real worker cycles. Repeat with a known eligible backlog and a matched
control. Verify generator headroom with separate client resources.

Publish three results per profile, topology and object-size distribution.
Report successful actions/s, requests/s and bytes/s alongside offered load.

| Measure | Decision rule |
| --- | --- |
| Foreground capacity | Highest repeated rate delivering the offered work within the declared miss, latency and error budgets. |
| Sustainable capacity | Highest foreground pass that also bounds eligible backlog and age, meets progress targets and drains induced debt on time. |
| Throughput under overload | Useful completion rate as demand rises beyond capacity. Show whether it plateaus or falls, including the cost of rejection. |

Plot arrivals, completions, backlog and age together. Include the first
failing rate, limiting resource where established, spread across repeats and
any open boundary. Compare equivalent points in the scan cycle so periodic
discovery does not masquerade as sustained growth. Check each worker class
and hot PG for starvation even when cluster totals look stable.

### Slice 10. Client retry and pacing behaviour

Run the same operation mix and dataset with four client behaviours.

| Mode | What it measures |
| --- | --- |
| Open-loop without retries | How the server handles demand independent of completion. Keep the existing diagnostic mode. |
| Fixed concurrency without retries | How much dispatch falls as requests occupy workers for longer. |
| Standard SDK retries | Backoff, retry amplification and the final application-visible result under continued demand. |
| Adaptive pacing | Whether throttling reduces new requests as well as retries. Compare SDK adaptive mode with an explicit additive-increase, multiplicative-decrease reference client. |

Record the SDK version, retry limits, deadlines, jitter and scope of shared
rate limits. Track logical demand, queued and dropped work, initial sends,
retry attempts, actual wire rate, successful completions and outstanding
work separately. Keep queues bounded and expose retired workers. Measure
attempt latency and total logical latency including queueing and backoff.

Use a controlled endpoint to vary latency and `SlowDown` independently.
Verify attempt accounting, bounded retries and recovery after throttling
ends. With a sustained source of demand, measure whether dispatch settles
near the slice 9 sustainable range while useful throughput holds up.
Predeclare the convergence band, settling time and observation period.
Report overshoot, oscillation, attempts per logical request, residual
client backlog and time to regain throughput. A growing queue, worker
retirement or silent drops cannot count as successful pacing.

#### Excess demand and verdicts

Predeclare the producer policy, queue bound, per-action deadline and
observation cutoff. Use bounded producer blocking by default for adaptive
runs. Test explicit producer rejection separately. Preserve the original
arrival schedule independently of producer progress, counting demand that
falls due while blocked. Measure blocking time from the original due time.
Keep the client bounded even when the schedule advances faster than it can
submit work.

At cutoff account for every due logical action exactly once as successful
on time, successful late, terminally failed, rejected by the client, dropped
or still outstanding. Split outstanding work into blocked, queued, backing
off and in flight. Count retries and server `SlowDown` responses separately
as attempts. Report the fraction of original demand fulfilled on time and
the final disposition after drain. Late success cannot erase a missed deadline.

Issue two independent verdicts for each paced trial.

| Excess demand | Pacing convergence | Demand fulfilment |
| --- | --- | --- |
| Producer blocks | Can pass if feedback limits new sends and retries within the declared band, useful throughput holds up and the client stays bounded. | Count blocked time against the deadline. Only on-time successes fulfil demand. |
| Client explicitly rejects work before admission | Can pass only if a declared feedback policy controls dispatch and reports each rejection to the producer. Queue overflow alone cannot demonstrate convergence. | Every rejected action is unfulfilled. |
| Client discards any arrival, even with a drop counter | Fail. | Fail regardless of the miss budget. |

**Any dropped arrival or unexplained loss fails both verdicts, regardless
of the miss budget.** Apply the on-time delivery budget only after confirming
complete accounting and zero drops. Use all due actions as the denominator.

In a controlled-endpoint test, schedule 10,000 actions with a 1% miss budget.
Have the client drop and count 50 arrivals and complete the other 9,950 on
time while meeting the convergence criteria. Assert 99.5% on-time delivery
and two failed verdicts. Repeat with 50 explicit producer rejections under
the declared feedback policy and zero drops. With all other criteria met,
both verdicts must pass.

Compare with a latency-only control and
show that `SlowDown` changes the client's send rate. A busy worker pool,
fixed rate cap or shrinking source of demand cannot establish that response.

### Slice 11. Sustained overload, fairness and recovery

For each bounded profile start below its sustainable rate, hold demand at
1.25×, 2×, 5× and 10× that rate in separate trials, then return to the
same low load before going idle. Use the open-loop control to verify the
generators can deliver the intended overload. In paced runs keep the same
upstream demand and measure what reaches the server. If the sustainable
rate is still open, label exploratory runs with absolute rates.

At 10× demand, report both [client verdicts](#excess-demand-and-verdicts).
For example, if 10,000 actions fall due and the client sustains 1,000
on-time successes while blocking the rest past their deadlines, fulfilment
is 10%. Pacing can converge while fulfilment fails the fixture's 1% miss
budget. Dropping the other 9,000 actions fails both verdicts. Exercise these
cases and explicit rejection against a controlled endpoint before interpreting
cluster results.

Predeclare separate latency budgets for accepted work and rejection.
Check for bounded queues and memory, prompt `SlowDown`, sustained useful
throughput and continued worker progress. Mix cooperating and unpaced
clients, stagger their starts and compare each client's share and longest
progress gap. Check cheap reads during write and list pressure. Measure
time to restore foreground service, client pacing and durable backlog
independently. Apply the correctness checks to all attempts.

### Slice 12. Broader workloads and interference

Expand the [workload model](#workload-model) with variable sizes, hot and
cold data, tenant skew, versioning, streaming and multipart uploads, copies,
backup and analytics. Repeat the curves and overload sequence with each
[interference source](#first-controlled-experiment) separately before
combining them. Include real lifecycle and maintenance cadences, slow peers
and route changes. Report the loss of sustainable throughput and recovery
time relative to a matched control. Separate route unavailability from
resource saturation before recommending an admission change.
