# Production Backpressure Plan

> **Blocked** as of 2026-12-28 pending the [multihost release gate](multihost-followup-plan.md),
> [bounded worker steps and metrics](background-worker-throttling-plan.md)
> and [representative workload evidence](production-workload-plan.md).
> See the [roadmap](README.md#active-plan-inventory).

## Scope

This plan owns production admission policy. The workload plan owns the
generator, scenarios and measurement protocol. The worker plan owns bounded
steps and resource accounting. The [feedback guide](../guides/feedback-loops.md)
describes the existing controls, including HTTP pressure gates and the Unix
RPC start-write limit. A fixed configuration already responds to load.

The single-host UAT soak concentrates metadata and sync traffic on shared
disks. Keep it as a failure amplifier. Confirm capacity limits on representative
hardware. Fix incorrect S3 outcomes or unbounded work as they are discovered,
independently of the capacity study.

## Goals

1. define capacity policy from repeatable multihost measurements
2. preserve S3 correctness and non-ambiguous write outcomes under overload
3. return S3-shaped `SlowDown` early enough for clients to pace load
4. keep foreground reads and bounded writes progressing while background work is
   saturated
5. avoid tuning decisions that merely optimize the test harness at the expense
   of real deployments

## Non-Goals

1. Do not relax AWS-visible S3 behavior.
2. Do not use client retries to hide server-side ambiguous commits, EOFs, or
   HTTP 500s.
3. Keep adaptive admission optional.
4. Do not infer production SLOs from the local six-process UAT soak alone.

## Evidence required before tuning

1. Verify bounded request work and typed overload outcomes under forced
   contention. Storage RPC saturation must not escape as EOF or SDK attempt
   timeout. Record the existing limits and reservations at each boundary.
2. Complete the multihost gate and verify worker step bounds and progress
   metrics. Distinguish foreground contention from worker-generated RPCs.
   Check signal scope and freshness across processes and route changes.
3. Use the [workload protocol](production-workload-plan.md#evidence-for-capacity-decisions)
   to establish a fixed-configuration baseline on separate clients, frontends
   and storage nodes. Include steady load, overload and recovery with and
   without background work. Record the first violated budget and identify
   the saturated resource. Reject inconclusive trials.
4. Select one failing workload and a matched control. State the proposed
   resource limit, expected effect, protected classes and rollback criteria
   before changing policy. Compare one change at a time with the same
   dataset, topology, arrival schedule and retry policy.

## Workload evidence from 2026-12-28

The [matched release trials](production-workload-plan.md#slice-6-release-comparison)
give a reproducible write-heavy pressure case at 60 actions/s. Recheck the
20/s write-heavy and 60/s read-heavy schedules before using them as controls. All
three use 8 KiB objects, 12 workers, three frontends and independent
host-local devices. The generator shares each host with services. Busy
workers, PG contention and elevated device use coexist. Isolate these costs
before selecting an admission policy. Measure recovery through the durable
safety scan, including the starting debt. The [recovery replay](production-workload-plan.md#direct-put-recovery-release-replay)
recorded four PUT 500s before the fix and none after it. The fixed build
missed the write-heavy soak drain deadline and exceeded the latency budget
in one short read-heavy repeat. The production gate remains open.

## Work Items

1. capacity resources and fixed policy
   - reuse existing admission classes and introduce shared capacity leases
     only where the measurements show cross-class interference
   - model frontend requests, streaming body buffers, internal copy bytes,
     per-node RPC sessions, shard reads, shard writes, bytes in flight,
     per-PG metadata mutation starts, metadata-command apply/recovery, and
     background worker leases
   - keep limits static until the harness can show which resource is actually
     saturated
2. side-effect-aware overload
   - before durable command/session/reservation identity exists, capacity
     failure may return `SlowDown` only if no durable side effect was created
   - after staging starts but before publish, return `SlowDown` only after the
     normal cleanup path proves no visible mutation committed
   - after publish/commit is known durable, return the committed result
   - if publish/commit outcome is unknown, fail closed with diagnostics rather
     than returning retryable overload
3. operation cost model
   - charge metadata-only operations for metadata/RPC units
   - charge reads for read RPCs, read handles, and response bytes
   - charge direct PUT, stream PUT, UploadPart, MPU complete, CopyObject, and
     UploadPartCopy for mutating starts, per-segment shard reads/writes, and
     bytes in flight
   - acquire capacity for unknown-size streaming writes one segment at a time
     before reading that segment from the client
4. foreground/background separation
   - reserve foreground capacity for PUT/GET/HEAD/list/control-plane requests
   - protect known-damage repair, durable recovery, reclaim and completion
     from starvation. Measure oldest eligible age and time to drain
   - bound and yield routine discovery, audit, lifecycle and migration work.
     Test sustained pressure and enforce a progress budget for overdue work
     when resource headroom permits
   - ensure background work keeps durable rows as the source of truth when it
     cannot acquire capacity
5. read/list separation
   - keep cheap read work (`GET`, `HEAD`, shard read, read-handle acquire)
     separate from expensive list/page/scan work
   - make list-heavy workloads feel overload before ordinary reads lose their
     low-latency reservation
   - ensure internal cleanup enumeration needed to finish already-admitted work
     does not compete with user list traffic as if it were new bulk work
6. completion pressure
   - reserve enough capacity for already-admitted work to finish or clean up
   - shift additional capacity toward completion/progress work when unfinished
     stream sessions, pending appends, pending metadata commands, staged
     payloads, or cleanup backlog grow
   - keep a configured nonzero floor for new starts
7. evaluate adaptive admission only if fixed limits leave a measured gap
   - compare simpler reservations, bounded steps and threshold policies first.
     Retain fixed settings if they meet the declared budgets
   - specify the resource, target, signal owner, sampling interval, minimum
     and maximum limits, rate of change and safe fallback for stale metrics.
     Test interaction with existing pressure gates and client retries
   - compare matched step, burst and soak runs. Measure settling time,
     oscillation, queue age, foreground tails and background drain time.
     Reject gains that depend on missed arrivals or accumulating work
   - keep experiments behind configuration and verify rollback to the
     baseline without abandoning admitted work
8. client pacing
   - return `SlowDown` early enough for SDK retries to pace clients
   - preserve `Retry-After`, with later tuning from overload debt once measured
   - ensure pacing does not depend on retrying transport EOFs or HTTP 500s

## Required Tests

1. production-style normal workload meets configured latency and error targets
   without `SlowDown`
2. overload profiles return bounded `SlowDown` and recover when load drops
3. large-object PUT, MPU, CopyObject, and UploadPartCopy do not starve bounded
   GET/HEAD traffic
4. list-heavy workloads do not starve cheap reads
5. background lifecycle/reclaim/repair/scrub load does not starve foreground
   PUT/GET/MPU workloads
6. unknown-size streaming writes acquire per-segment capacity before reading
   body bytes
7. staged writes that hit capacity failure clean up before returning `SlowDown`
8. unknown publish outcomes fail closed and never return retryable overload
9. if trialled, adaptive admission remains inside configured min/max limits and improves
   stability compared with fixed policy on the same harness profile
10. the single-host six-process UAT soak remains useful as an overload
    amplifier, but failures from that profile are not treated as production
    throughput evidence without confirmation from production-style profiles
11. eligible background work progresses under sustained foreground pressure
    and induced debt drains within its declared budget after overload
12. stale or missing signals and process restarts cannot disable protected
    completion and recovery paths

## Exit Criteria

1. fixed production-style workload profiles are repeatable and produce stable
   metrics
2. foreground/background and read/list separation are validated under forced
   pressure
3. side-effect-aware overload tests prove no duplicate mutation, leaked
   reservation, leaked read handle, or orphaned visible payload
4. adaptive admission is either justified by harness data and enabled behind a
   conservative default, or deliberately deferred with fixed limits retained
5. documentation distinguishes overload-amplifier UAT results from
   production-style capacity evidence
