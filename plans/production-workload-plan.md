# Production workload and performance testing plan

> **Active** as of 2026-12-28. The [workload client](../guides/s3-workload.md)
> includes [local timeline collection](../guides/s3-workload.md#collecting-a-local-timeline).
> [Interference checks](../guides/s3-workload.md#verifying-interference) now run on disposable local servers.
> [Multihost schedules](../guides/s3-workload.md#multihost-schedules) preserve aggregate demand across generator counts.
> Next compare release builds in repeated trials and continue [worker instrumentation](background-worker-throttling-plan.md).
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

Small local runs validate the harness. Use dedicated multihost runs for
capacity decisions and longer soaks to detect drift. Hand the backpressure
plan a reproducible baseline for each proposed policy change, including the
failing case, unaffected control classes and evidence of generator headroom.
