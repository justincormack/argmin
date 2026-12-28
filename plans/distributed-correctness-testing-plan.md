<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Distributed correctness testing

Roadmap status **Active**, 2026-12-15. The [checker and recorder](../crates/s3-history/README.md)
have verified frontend exit after PUT publication and a short storage
outage with the original disk. A longer storage-only outage demonstrated
automatic spare activation and exposed incomplete historical backfill.
The leadership transfer trial separates the new-term fence and explicit
clock recovery from later automatic placement recovery. A repeated intact-disk
outage trial now checks retained data and accumulated work on one cluster.
The spare trial now records original-disk re-admission separately after its
replacement verdict. A two-fault trial confirmed that the returned node
can serve as the spare on the same cluster, while exposing a durable backfill
claim that did not drain within the recovery budget.
This work proceeds independently of production recovery and automatic rejoin.

## Decision

Build an independent S3 history checker first. Use it against running servers
before building a deterministic simulator. Keep the same checker when we
start generating failure schedules. The first deliverable takes a saved
history and explains whether the client observations can all be true in one
legal execution. It needs no cluster, fault injector or production changes.

This plan owns the checker, recorder, workloads, replay corpus and focused
simulation work for [multihost Phase 5](multihost-followup-plan.md#phase-5-independent-correctness-evidence).
The [multihost plan](multihost-followup-plan.md) owns production recovery,
operator procedures and release criteria. The [bounded model checking
plan](bounded-model-checking-plan.md) owns small protocol models. Continue
those models and [durability work](../guides/durable-storage.md) in parallel.
Give each discovered defect to the relevant production workstream with a
reproducer and an acceptance test. Keep the original failure in the corpus.

## What we need to measure

Report three results separately for every scenario.

| Question | Evidence |
| --- | --- |
| Did clients observe a legal S3 history? | Request intervals, responses and returned bytes, checked independently of server state. |
| Did the system make progress? | Successful operations by phase and frontend, errors, longest period without success, and recovery after faults stop. |
| Did internal recovery finish safely? | Where observable, exact pending commands, replica progress, cleanup obligations, route references and PG state before and after recovery. |

A cluster that refuses every request can have a legal history. A cluster that
eventually returns the right value can still have served a stale read earlier.
An operator can restore availability after automatic recovery stalls. Preserve
all three distinctions in the result. Mark unavailable evidence as unmeasured.

The current [atomicity tests](../crates/s3-tests/tests/atomic.rs) and
[multihost soak](../scripts/uat-multihost-raft) provide useful controls.
The soak reuses one body for its persistent probe keys and can explicitly
transfer the probe's metadata PG before testing outage writes. The storage
trials below use identifiable writes and an unassisted recovery interval
alongside the existing operational drills.

## 1. Offline checker

### Contract

Start with a fresh bucket, versioning never enabled, one authorized principal,
known absent keys and no outside writers, lifecycle actions or bucket changes.
Use unconditional whole-object PUT, GET, HEAD and DELETE. Document the
observable AWS contract for these cases beside the checker fixtures. Reuse
the [S3 compatibility tests](../crates/s3-tests/tests) and run focused AWS
comparisons through the project scripts for unclear semantics. Keep injected
failures on our own clusters.

Check per-key linearizability. Each completed operation must fit at one
instant between invocation and completion in an ordering that explains all
observations. Model each key as absent or holding one value. A successful
PUT sets the value, a successful DELETE leaves the key absent, and GET and
HEAD must each agree with one possible state during their respective
intervals. A missing-key response
observes absence. Validate complete GET bytes and the observable metadata
for each read. HEAD can only distinguish values its headers distinguish.
Treat ETags as opaque. Check status, error shape and body completeness
separately so a wire failure cannot disappear inside a legal ordering.

Keep the model pure and test-only. The [`s3-history` crate](../crates/s3-history)
can be shared by storage tests and the S3 driver without introducing a
server dependency. Keep HTTP decoding,
artifact encoding and server diagnostics outside the model. Never use
production metadata apply, routing decisions or logged commit order to
determine the expected result.

### Attempts and uncertain outcomes

Record one invocation per physical request attempt. Link retries with a
logical operation ID. Even byte-identical retries can have separate effects.
Define and test a classification table for each supported operation.

| Observation | Treatment |
| --- | --- |
| Complete success or definitive read result | Required operation with its observed result and completion bound. |
| Proven unsent request or specified rejection that guarantees no effect | No mutation. Check the response contract independently. |
| Dispatched mutation with lost reply or genuinely uncertain outcome | Allow omission or one effect after invocation. A client timeout alone gives no upper bound on when the server finished. |
| Truncated read, unexpected error, unsupported outcome or broken trace | Preserve the evidence and report the wire failure or incomplete check explicitly. Never silently discard it. |

For example, PUT A succeeds, then PUT B starts and times out. A later GET
may return A or B. Once a GET has returned B, a subsequent GET cannot
return A without another write. The checker must find a *single* explanation
for both reads. Blanket permission to return either value would miss the bug.

### Search and acceptance

1. Partition the initial workload by bucket and key. Order an operation before
   another when its completion precedes the other's invocation. Explore legal
   orders of overlapping operations, including the uncertain effects above.
2. Use bounded backtracking with memoization of the remaining operations,
   pending choices and model state. Start with short histories on fresh keys.
   Never cut across an unresolved write or discard possible states at a
   window boundary.
3. Return a legal ordering, an explained violation after exhaustive search,
   or an inconclusive result with the reason. Record search bounds and work
   performed. Exhaustion, incomplete input and unsupported semantics cannot
   pass a gate. Diagnose the first violating bucket/key in lexical order.
   Another key may have failed earlier. Find a prefix that includes every
   invocation up to the cut, treating unfinished attempts as pending.
   Arbitrarily removing a write can manufacture an impossible read.

**Exit gate.** Compare the checker against a simple exhaustive permutation
reference on tiny generated histories. Accept legal overlapping writes, both
possible lost-reply outcomes and deletes of absent keys. Reject stale reads
after acknowledged writes, impossible reversals, resurrection after delete,
wrong-key bytes and inconsistent HEAD metadata. Test invalid input and
budget exhaustion. Commit small passing and failing fixtures with expected
verdicts and a documented offline replay command.

### Offline evidence

The first implementation uses a versioned JSON event stream, exact bytes,
opaque ETags and lengths. It accepts up to 64 attempts per key and defaults
to 100,000 search states across keys and prefix diagnosis. Unsupported HTTP
outcomes are inconclusive. The recorder must validate HTTP framing and
decode S3 errors before projecting a complete observation.

The v2 trace uses padded Base64 for exact request and response bytes.
In three debug replays of a single 4 MiB PUT containing the byte sequence
0–255 repeated, peak RSS measured with `/usr/bin/time -f %M` fell from
134–135 MiB with JSON arrays to 17–20 MiB. Replay still holds all decoded
payloads in memory. See milestone 2 for aggregate measurements.

The focused suite (`cargo nextest run -p s3-history`) includes CLI replay of
nine fixtures and an independent permutation comparison of 15,000 tiny
histories. See the [format and replay instructions](../crates/s3-history/README.md).
These are synthetic histories. No live cluster behavior was measured.

## 2. Recorder and healthy baseline

Add a driver alongside the [S3 test binaries](../crates/s3-tests/src/bin).
Use the ordinary signed HTTP path to a configurable set of endpoints. Disable
hidden retries or instrument every attempt below them. Check the recorder
against a controlled endpoint that drops a response and counts requests.

- Use one client supervisor with a monotonic clock and a shared event sequence
  across frontends. Record invocation before dispatch and completion after
  consuming the response. Record timeouts, disconnects and unfinished attempts.
  Preserve concurrency. Never order clients by comparing host wall clocks.
- Save a versioned history with the run ID, build, topology, workload seed,
  initial state, client, endpoint, attempt IDs, operation, bucket, key, value
  identity, lengths, digests, relevant headers, status and error code. Include
  fault and operator events. Keep credentials and signed headers out of artifacts.
- Generate a distinct reproducible body for each logical write from the run,
  key and write sequence. Retain exact retry inputs. Check returned bytes
  against the generated body. Record request IDs and available route, node and
  command evidence separately for diagnosis.
- Start on one frontend, then use two frontends concurrently on a few hot keys
  and independent control keys. Include ordered write/read pairs across
  frontends, racing overwrites, deletes and final reads from each frontend.
  Preserve all observations before cleanup.

**Exit gate.** Replay a saved run offline with the same verdict. Report actual
overlap, cross-frontend operations, ambiguity counts and search cost. Require
the intended operations to have run successfully in the healthy baseline.
Demonstrate that changing a body or inserting a stale read is detected.

### Healthy local evidence

The [recorder](../crates/s3-tests/src/bin/history_record) uses a dedicated
listener per coordinator, with shared storage and one PG in the local test
process. [Run and replay instructions](../crates/s3-history/README.md#record-a-healthy-baseline)
also cover targeting external endpoints. These local runs exercise HTTP
and cross-coordinator visibility. Placement independence, process failures
and recovery remain unmeasured.

| Local frontends | Attempts | Overlapping pairs | Ordered reads after another frontend's uncontested PUT | Ambiguous mutations | Search states in sample |
| --- | --- | --- | --- | --- | --- |
| 1 | 27 | 4 | 0 | 0 | 27 |
| 2 | 33 | 4 | 9 | 0 | 33 |

Both 4 KiB runs were legal and replayed identically. Overlap counts client
intervals. Search work can vary with the race order. In a two-frontend
debug run with 4 MiB values, the 21 retained payloads occupied 84 MiB
decoded and the trace occupied about 112 MiB on disk. Peak RSS measured
with `/usr/bin/time -f %M` was 202,008 KiB for the recorder with its local
server and 101,076 KiB for standalone replay. The reports matched.

The external endpoint path also passed against a separate all-in-one
`argmin-s3` process on loopback HTTPS with the test CA and 16 PGs. All
27 attempts received the expected response, with four overlapping pairs
and identical standalone replay. This run used a single endpoint.

The [recorder tests](../crates/s3-tests/src/bin/history_record/tests.rs)
count one complete signed PUT when the peer drops the reply. The result is
an uncertain write and a failed healthy gate. Substituting stale bytes and
their original ETag after both overwrites complete, or changing one byte
of a successful GET, produces a violation. Malformed framing or error XML
cannot satisfy the gate.

A refused DELETE is unsent. A missing-object read after a successful PUT
and that refused DELETE must fail the safety check. Progress requires
the expected status and operation-specific response shape. The recorder
retains unexpected S3 errors, including HTTP 500, in the saved history.

## 3. Failures and recovery on real processes

Reuse [local process UAT](../scripts/uat-s3-tests) and the multihost harness.
Keep the recorder outside the failure domain. Run traffic across faults to
check client histories. Pair those runs with quiet recovery trials to test
whether workers discover outstanding work themselves. Begin with one fault
at a time, then combine them.

| Scenario | Additional observation |
| --- | --- |
| Frontend exits during PUT, including response loss | Read through a survivor, retain the uncertain attempt and record any explicit retry. |
| Storage replica stops and returns with its disk | Track affected and independent PGs, pending work, catch-up and subsequent reads and writes. |
| Storage-only outage with an eligible spare | Stop only the storage process. Verify the same authority leader and term throughout. Observe spare selection and activation while storage is down, without administrative transfer or clock intervention. |
| Authority leadership changes during recovery | Verify the clock fence in the new term. Record clock reestablishment and measure subsequent automatic convergence separately. Check old-route rejection and acknowledged data. |
| Repeated outage and return | Check historical payload reads, cleanup backlog and whether each cycle leaves additional work behind. |

For every run declare the supported faults, topology, required participants,
expected availability, recovery conditions and observation budget up front.
Distinguish restoring connectivity or starting the original process from
re-admitting a node, restoring placement, completing backfill and replacing
lost durable state. A running process alone establishes none of the latter.

### Recovery attribution

A new Raft leadership term requires [explicit authority clock recovery](../guides/control-plane-clock-and-lease-model.md#explicit-authority-recovery).
As in the [multihost harness](../scripts/uat-multihost-raft), record the
blocked reason, term, administrative `control-plane-reestablish-authority-clock`
operation and confirmation of serving clock health. Count this intervention
even when scripted. Start a separate convergence measurement at confirmation.
Keep the time spent fenced in the end-to-end availability result. If leadership
changes during the storage-only trial, repeat it under stable leadership.

1. **Quiet recovery.** Stop and drain all foreground S3 traffic, including
   health probes, reads and retries. For autonomous discovery trials, do this
   before injecting the fault so earlier reads cannot queue the repair.
   Capture outstanding obligations immediately before and after each quiet
   interval using diagnostics that cannot enqueue or advance recovery.
   Include affected shards, pending commands, repair and backfill work,
   cleanup obligations and actual PG placement. An empty queue alone cannot
   establish that missing work was discovered. Measure the outage and return
   separately, letting only ordinary discovery and workers run in each.
2. **Validation reads.** After the closing snapshot, resume reads through
   each serving frontend and capture the same evidence again. A successful
   [GET can schedule shard repair](../crates/storage/src/cluster/shard_maintenance.rs).
   Report read-assisted recovery separately. If progress starts after reads
   resume and its cause is unclear, leave attribution unresolved. Resume
   writes and check independent PG progress after the read-only phase.
3. **Operator assistance.** Preserve the result and last blocker before any
   manual transfer, rejoin or forced cleanup. Record each intervention in
   the same history and measure subsequent progress separately. Distinguish
   safe fencing from a recoverable PG that fails to resume within budget.
   Track each known gap with an owner.

### Exit gate

Declare the intended fault boundary and its evidence before each run. Only
count a scenario as exercised when the trace confirms fault activation at
that boundary. Retain the affected in-flight attempt IDs and intervals for
traffic runs, or evidence of silence for quiet trials. Verify actual metadata
and payload placement for affected and control keys. Record observed recovery
transitions, including epochs, acting sets and any stalled state.

For a lost PUT reply, show that the frontend received the specific attempt,
exited while it was in flight and the client never received a complete
reply. For loss after publication, also require durable evidence that
publication preceded the exit. Keep
that evidence outside the history checker. A missed or unverified boundary
is **unexercised** even if the history is legal. A confirmed fault followed
by stalled recovery is an exercised case with a recorded recovery gap.

Publish a repeatable baseline by scenario, including manual, unresolved and
unexercised cases. Retain histories, logs, topology, fault timing and replay
instructions. A passing rerun cannot erase an earlier failure. The checker
can ship while recovery gaps remain open.

### First real-process evidence

The [frontend exit trial](../crates/s3-history/README.md#lose-a-put-reply-after-publication)
uses the local UAT harness, two frontend processes and two storage processes
with static placement, 16 PGs and one data plus one parity shard. The
[recorder](../crates/s3-tests/src/bin/history_record/frontend_exit.rs)
owns the exiting child. A debug-only hook takes a placement snapshot after
the single-segment PUT commits and waits on a private pipe. The supervisor
verifies the marker against the pending PUT's PID, bucket, key, request
digest and committed placement. Only while the PUT is still outstanding
can it release the child to exit before the reply. A late marker cannot
qualify an earlier disconnect. The supervisor records verification and
release times and checks acknowledgement, exit status and response loss.
The parent writes the authoritative `result.json` after the recorder exits
and all three required participant checks complete. A missing result,
failed recorder or missing participant cannot pass.

In five consecutive synchronized iterations, all 33-attempt healthy baselines and all
eight-attempt fault histories were legal and replayed identically. Each
fault run recorded one ambiguous PUT at attempt 5. The survivor served
the published value and control key and completed another write and read
within 24–31 ms of the lost reply, rounded to milliseconds. Metadata and
payload routes and shard locations matched across the exit for both keys.
This measures continued service with intact storage. No placement change,
repair, automatic rejoin or authority clock recovery was exercised.

### Storage replica return with its original disk

The [paired trial](../crates/s3-history/README.md#stop-and-return-a-storage-replica)
stops one storage process between requests and verifies exit before releasing
any outage traffic. A single local authority stays up. The outage is shorter
than the configured ten-second lease. Restarting the same disk is the only
environmental restoration. The gate requires the authority to observe a new
incarnation and all eight PGs to serve on their original acting sets before
reads resume. No operator command changes placement during the trial.

Exploratory two-second and six-second observations each found seven of
eight PGs serving after the listener returned. In both quiet trials the
stopped node had been the payload primary. Attempt 13, a PUT targeting
that PG, returned `503 SlowDown`. The histories were inconclusive.
The [activation fence](../crates/storage/src/control_plane_lease.rs)
protects a previous primary until its lease deadline plus clock skew
allowance. The trial now records the original primary and samples the
serving map throughout a quiet window of at least two seconds, allowing
15 seconds including the closing snapshot. This covers the ten-second
lease, skew allowance and time to peer. A missed deadline still fails.

Three consecutive paired iterations produced legal, reproducible histories
of ten attempts in quiet mode and fifteen under traffic. The latter included
an affected GET and an independent PUT and GET while the replica was down,
then a second GET of that write after restart. The gate verifies continuous
shard evidence and monotonic replica log positions across snapshots.
Repair and backfill counters must stay stable while each snapshot reads
the control plane and disks. Newly pending or completed repair or backfill
work during validation or after writes resume leaves autonomous convergence
unconfirmed and read assistance unresolved.
In a separate pair the stopped node initially held the payload primary.
The first quiet sample with all eight PGs serving in a new epoch arrived
about 11 seconds after the return snapshot. In the next trial the primary
stayed on the survivor and the closing observation began after 2.3 seconds.
The initial shards were intact, no durable catch-up work was observed, and
validation reads showed no repair or backfill writes. This covers ordinary
peering after a brief restart.

### Automatic replacement during a storage-only outage

The [spare trial](../crates/s3-history/README.md#replace-a-storage-replica-while-it-stays-down)
uses three Raft voters and four storage processes on one machine. The
certified topology has eight PGs and EC 2+1. Storage 0 holds shard 0 of
the affected object on PG 0. The metadata and control payload stay on
independent PGs. The supervisor stops storage 0 between requests and keeps
it down through validation and subsequent writes. No operator changes
placement or reestablishes the clock. Each mode needs fresh disks because
the first replacement consumes the available spare.

In the first pair, five PGs replaced storage 0 automatically under stable
authority leadership. All eight PGs served on nodes 1, 2 and 3 after
56–58 seconds. Both histories were legal. When node 1 held the original
payload primary in the quiet trial, the worker wrote three shards and
the new files matched their original hashes before validation. When node
0 held the primary in the traffic trial, the same routes activated but
the affected payload still occupied its old locations. The independent
outage write remained intact. That trial initially closed two seconds
after activation. The observer now allows the remainder of the 120-second
budget for historical backfill and outstanding work. A stable map and
complete shard files can precede retirement of a durable claim. Retry
the closing snapshot until both the disk and queue evidence are clean
or the budget expires. Lease expiry during the outage can temporarily
interrupt serving without invalidating an observed process stop.
Retain applied positions and fingerprints from every closing attempt.
Check them in order with the named snapshots so that later catch-up cannot
hide a rollback or conflicting state. Bound the independent write's placement
epoch using authority observations before and after its request interval,
including when peering interrupts the serving map.

**Original failure.** A second pair exercised loss of the original
payload primary in both modes. Voter 101 stayed leader in term 1. The
supervisor observed no transfer, clock intervention or additional S3
traffic. Both histories replayed identically.

| Trial | Scheduled requests successful | All PGs active on survivors | Closing observation | Historical shards reachable |
| --- | --- | --- | --- | --- |
| Quiet | 10 of 10 | 55.8 s | 119.7 s | 2 of 3 |
| Traffic | 15 of 15 | 57.4 s | 119.4 s | 2 of 3 |

The frontend scanned for candidates hundreds of times, enqueued none
and wrote no backfill shards. The stopped disk retained all three original
acknowledgements. The two surviving shards were sufficient to read the
object, and the durable queues were empty. Neither validation nor new
writes restored the missing redundancy. Losing another shard could make
the original object unreadable.

**Recovery verification (2026-12-18).** The
[multihost fix](multihost-followup-plan.md#33-automatic-unavailable-node-placement-reconciliation)
removes the dependency on the original primary's acknowledgement table
when that primary is unreachable. The quiet baseline at `2b4499e1`
reproduced the stall through 119.4 s. The local regression also reproduced
the scanner deferring its only candidate with the old primary offline.

Run `history-spare` and `history-leadership` in quiet and traffic modes.
Check `initial_payload_primary` because startup can elect different primaries.
Require the stopped node to be the original PG 0 primary. Before validation,
all three original hashes must appear at the current locations with matching
acknowledgements, stable replicas and no outstanding work. Every new and
backfilled shard, including parity, must match its acknowledged size and
CRC-64/NVME from its first observation. Track re-admission separately.

The four qualifying trials stopped storage 0 with `initial_payload_primary`
equal to 0. Times below run from the start of the outage observation,
including any leadership transfer. Each trial enqueued one segment and
wrote three shards. The closing snapshot confirmed the original hashes,
sizes and CRC-64/NVME acknowledgements on the new placement, stable
replicas and empty recovery queues. Validation reads caused no further
repair or backfill. All four histories replayed as legal.

| Authority | Trial | All PGs active | Closing snapshot before validation | Original shards at current locations |
| --- | --- | --- | --- | --- |
| Stable | Quiet | 60.8 s | 63.0 s | 3 of 3 |
| Stable | Traffic | 55.6 s | 58.1 s | 3 of 3 |
| Transfer | Quiet | 60.2 s | 62.4 s | 3 of 3 |
| Transfer | Traffic | 58.0 s | 60.3 s | 3 of 3 |

The first stable traffic attempt restored the shards but a poll showed
the authority leader was not serving. The supervisor classified the
scenario as unexercised. The table uses the `history-spare-traffic`
rerun. Both evidence test suites passed (31 spare and 49 leadership checks).

**Post-backfill-fix rerun (2026-12-19, `33fc3db5`).** Fresh quiet and traffic
trials passed for both stable authority and leadership transfer. Each stopped
the original PG 0 primary (node 0), exercised the fault and closed before
validation reads. Historical payload placement and all snapshot blockers
passed; repair and backfill counter deltas through validation were zero and no
work remained pending. Each trial completed three backfill writes before
validation. Quiet histories contained 10 attempts and traffic histories 15;
all four replayed as legal. Times below are from the outage observation start.
The two leadership trials explicitly transferred Raft leadership and
reestablished the authority clock before measuring automatic placement recovery.

| Authority | Mode | First and sustained activation | Closing observation | Independent outage write |
| --- | --- | --- | --- | --- |
| Stable | Quiet | 57.3 s | 59.6 s | Not scheduled |
| Stable | Traffic | 55.6 s | 57.8 s | Placed |
| Transfer | Quiet | 56.5 s | 58.7 s | Not scheduled |
| Transfer | Traffic | 56.4 s | 58.7 s | Placed |

Both stable-authority readmission reports again classified the returned node
as `readmitted_unplaced`. The first rerun attempt failed while linking the UAT
binary (`ld` received SIGBUS), before any trial began; a fresh build and all
four subsequent trials completed. Artifacts are under
`/tmp/argmin-history-spare-quiet-retry-20261219`,
`/tmp/argmin-history-spare-traffic-post-fix-20261219` and
`/tmp/argmin-history-leadership-post-fix-20261219` on the test host.

After the replacement verdict, the stable-authority spare trial now restarts
the original disk and observes node re-admission separately, without S3
traffic. The quiet and traffic runs both found a higher storage incarnation
and restored lease with unchanged observed acting-set membership. In the
quiet run the authority advanced the placement epoch from 33 to 35. Three
polls had no serving map during peering; the subsequent full map showed the
same members and the saved `readmission.json` classified the node
`readmitted_unplaced` after 1.8 seconds. The traffic run produced the same
classification; both saved observation streams produced the same
classification on offline replay.
The readmission gate now requires the lease deadline to exceed the serving
authority's committed timestamp, no committed-time regression, unchanged
incarnation in every stopped-node snapshot and replacement transition poll,
and monotonic incarnation after restart. A complete serving map without the
stopped node's record is contradictory. Every available serving map must be
complete, have a primary in each acting set and a uniform, nonregressing
epoch. Peering may temporarily withhold the map.
If the pre-restart map is unavailable, the readmission report records that
missing baseline as `unconfirmed` without changing the replacement verdict.
This establishes readmission as an unplaced node, not selection as a spare.
The next repeated-fault trial must
confirm selection and historical backfill after another serving node fails,
while retaining the earlier replacement evidence and a single S3 history.

### Authority leadership changes during storage recovery

The [leadership trial](../crates/s3-history/README.md#transfer-authority-during-storage-recovery)
uses the same storage outage and transfers authority after storage 0 loses
its lease, while its acting sets still need replacement. Keeping all three
voters running isolates a single change of leader from the extra term
changes possible during voter restart. This trial exercises a requested
transfer. Abrupt voter loss and rejoin remain separate scenarios.

The supervisor records both administrative commands, the actual election
winner and the last full snapshot before each intervention. An election in
a newer term exercises the leadership change. Failure to fence the clock
then fails the gate. Require the specific runtime map refusal, a single
clock reestablishment and fresh evidence that the clock is bound to that
term. Reject conflicting leaders within a term and any evidence of serving
through the clock fence, including during partial election observations.
After clock recovery, check every poll through validation. Reject a map
served without the recovered authority or an explicit clock refusal,
including a timestamp regression or excessive forward jump reported by
the runtime map RPC between otherwise healthy status observations.
Temporary map unavailability during PG peering can coexist with a healthy clock.
The committed timestamp high-water mark must never regress across serving
leaders, the clock command reply or subsequent validation snapshots.
Start the 120-second placement budget at confirmation. Require first
replacement activation after confirmation and time it separately from the
final uninterrupted interval of stable routes. Count the
whole wait in the client timeline. Both modes drain S3 before the transfer,
so scheduled request success cannot establish continuous S3 availability.

Require renewed leases and a read-only control request on PG 7 that succeeds
on the new epoch and explicitly rejects the captured pre-transfer epoch.
Check acknowledged data across the interventions and enforce the same
historical redundancy and outstanding work requirements as in the stable
authority trial.

In the first complete pair voter 101 transferred leadership to 102 in
term 2. The clock fence blocked the runtime map. One administrative
reestablishment advanced the new leader's local clock generation from
2 to 3 in each trial. Both histories replayed as legal.

| Trial | Scheduled successes | Fence observation to confirmation | Confirmation to all PGs active | Confirmation to closing snapshot | Rejected and current PG 7 epochs |
| --- | --- | --- | --- | --- | --- |
| Quiet | 10 of 10 | 220 ms | 45.5 s | 119.2 s | 18 and 33 |
| Traffic | 15 of 15 | 224 ms | 45.5 s | 119.7 s | 15 and 30 |

Both original gates failed on the [same historical backfill gap](#automatic-replacement-during-a-storage-only-outage).
Storage 0 was the original PG 0 primary. Shard 0 remained on its stopped
disk. Only shards 1 and 2 were reachable, and the worker wrote no backfill
shards through the end of validation. The independent outage PUT survived.
Keep both leadership modes in the production backfill regression alongside
the stable-authority trials.

### Repeated intact-disk outages on one cluster

The [cycle trial](../crates/s3-history/README.md#repeat-storage-outages-on-one-cluster)
uses the return topology above but keeps one bucket, recorder and history
across two to sixteen node-2 stop and restart cycles. Every cycle uses a
fresh set of keys. Later validation reads include all previous keys. Quiet
and traffic outage schedules alternate. The same-disk and per-cycle recovery
gates still apply, including a no-foreground-S3 quiet interval before reads.
The aggregate gate derives retained keys and their data PGs from prior
successful PUTs and committed metadata rather than trusting the next
scenario's validation list. It rejects missing, extra and duplicate entries.
It also requires exact setup requests between cycles, unchanged retained
shards, monotonic replica positions and fingerprints, continuous storage
incarnations across the full observation sequence, and live final participants.
The history and attempt observations must correspond one-to-one in invocation
order, with non-overlapping intervals for this sequential workload. Every
cycle must contain its exact post-validation PUT/GET sequence within the
barriers. Failed writes remain explicit blockers while the per-cycle fault
and recovery reports remain available. Per-cycle results alone cannot pass
the aggregate gate.

The first three-cycle run had 61 completed S3 attempts and one legal history
with an identical offline replay. All three faults were exercised and all
three cycles converged before validation reads with no read-assisted work.
The aggregate result passed; a later four-cycle run passed too. In-memory
regression cases reject retained membership and PG changes, a retained shard
change, an unrecorded request, a replica or incarnation rollback, and a
missing final participant even when the individual cycle reports pass.
This trial measures repeated intact-disk return. Repeating a long outage
that consumes the sole spare requires explicit node re-admission or another
spare; record either intervention before attributing recovery.

### Repeated spare replacements on one cluster

The [two-fault trial](../crates/s3-history/README.md#replace-a-second-storage-replica-after-readmission)
keeps one recorder, bucket and history across two quiet spare replacements.
It stops node 0, waits for automatic replacement onto nodes 1, 2 and 3,
and then restarts node 0 with its original disk. Its separate readmission
observation must classify node 0 as leased but unplaced. The next fault
stops node 1; the replacement must select the returned node 0, making
nodes 0, 2 and 3 the serving set. No administrative placement or clock
operation is issued.

Each cycle writes independent PG 0 and PG 7 objects, preserves every earlier
write, and validates retained objects only after a no-foreground-S3 quiet
interval. The gate checks fault activation, stable authority, exact S3
attempt order and one-to-one history correspondence, readmission evidence,
all eight PGs, active shard bytes and acknowledgements, outstanding work,
replica log progress across observations, and final participant status.
It excludes inactive old copies from restored-redundancy evidence and
requires each retained segment's original identity on every active metadata
replica. It normalizes native SQLite BLOB rows and saved JSON rows before
comparing identities in the live observer and offline replay. Fresh PUT
epochs are bounded by the observed serving maps, while
retained segments keep their original epochs. The gate checks the returned
node's incarnation and active lease deadlines, authority and committed-time
continuity across readmission, nonregressing placement epochs, and the final
contiguous settling interval before validation. A polling gap restarts that
interval, including a gap during slow closing-snapshot collection; the live
observer checks the collected timestamp before accepting the snapshot.
Survivor process identities must persist across readmission,
the stopped victim must remain down in full retry snapshots, and maintenance
counters must stay stable through the second cycle's opening snapshot.
Pending durable work and queue depth in the readmission snapshot also block
convergence even if the obligations clear before the next cycle.
It retains per-cycle diagnostics when the aggregate verdict fails or evidence
is incomplete.

Three pre-fix runs exercised both faults. In the last of these, all 28 S3 attempts
succeeded, the one history replayed as legal, and the returned node 0
served as the second replacement. Both cycles had matching active shard
files and acknowledgements. Native SQLite segment rows matched their saved
JSON identities in the live observer, and cycle 1 closed cleanly after
57.5 seconds. Cycle 2 did not converge. After the
120-second observation budget and subsequent validation, a durable PG 0
backfill claim remained on node 2, with a saved connection error naming
stopped node 1. The route had already excluded node 1. The gate reports
`converged_before_reads=false` and `passed=false` for cycle 2.
The [production fix](multihost-followup-plan.md#repeated-spare-replacement-backfill-claim-2026-12-18)
drains queues on former primaries that remain active replicas. During the
2026-12-19 rerun, node 3 and node 2 both held retrying PG 0 rows for the
same epoch 16 segment, targeting epochs 37 and 40 respectively. Both
queues drained. PG 0 closed at epoch 66 on nodes 3, 0 and 2. The unmodified
live gate passed both cycles before validation reads after 60.0 and 72.0
seconds. All 28 requests returned HTTP 200 and replay was legal.

The 23 offline gate tests pass on both captures. They inject a former
primary's outstanding work and a retry snapshot explicitly so successful
trials also exercise those failure checks. They reject retained-shard or
active-metadata loss, stale incarnation or lease evidence, authority or
placement epoch contradictions, fresh writes with historical epochs,
missing settling observations, incomplete request evidence, replica
rollback and foreground traffic in the quiet interval.
Native SQLite rows match the saved JSON segment identities; an early polling
gap followed by a long stable interval still confirms sustained convergence.

## 4. Deterministic publication and recovery pilot

Start once the checker and real-process baseline are usable. The
[publication model](../crates/storage/src/cluster/request_ops/publication_model.rs)
already drives real publisher attempts. The [control-plane lifecycle
model](../crates/storage/src/control_plane/tests/model_checking.rs) treats
installation and convergence as atomic events. Explore what can happen
between those events.

The [storage-cluster invariant](../guides/storage-cluster-invariants.md#invariants)
and [M4 register](multihost-followup-plan.md#phase-0-fault-model-and-executable-safety-case)
were reconciled with the [metadata publication contract](../guides/metadata-command-stream.md)
and [Direct PUT implementation](../crates/storage/src/cluster/payload_operations.rs)
on 2026-12-19. Payload shards remain all-required, while replicated Direct PUT
metadata may acknowledge witness-plus-primary publication with a retained exact
pending command for trailing convergence. Cross-PG dependencies retain their
stricter convergence requirement. The existing publisher and Direct PUT tests
cover local handoff. The next task is the deterministic schedule below, which
must establish route-change, process-loss, payload-retention and independent-PG
evidence.

### First schedule

1. Commit a known value. Overwrite it through frontend A. Confirm the witness
   and primary, fail the trailing replica apply, and observe success.
2. Lose frontend A. Delay heartbeat delivery, expire the failed replica's
   lease and advance the epoch. Have frontend B read and attempt another
   overwrite while recovery and placement reconciliation compete.
3. Return the replica, deliver delayed observations and run normal recovery
   and reclaim. Vary the order. Include a control with a lost client response
   in place of confirmed success.

Check every client observation. Also check exact command identity after
publication, rejection of unsafe transfer or stale mutation, retention of
reachable payloads and cleanup routes, and progress on an independent PG.
After healing, schedule production maintenance fairly for a stated number
of rounds. Require the implementation to discover its own work. Preserve
the [pending transfer and proof-gap cases](../crates/storage/src/control_plane/tests/transitions.rs)
as controls where safe transfer can be blocked.

### Implementation and expansion gate

- Use the existing single-authority state machine, three storage nodes,
  two frontend handles, two PGs and real SQLite and shard files. Add a
  fourth storage node for spare placement and for isolation checks where
  the control PG must exclude the failed node. Verify actual placement
  before asserting that a PG is unaffected. Drive real production
  decisions through existing scheduling hooks and node-client boundaries.
  Identify which observations are storage-level and replay representative
  cases through signed HTTP before claiming S3 coverage.
- Control delivery, reply loss, restart, clock advancement and maintenance
  steps explicitly. Distinguish a durable effect with a lost reply from a
  request never sent. Record any uncontrolled scheduling. Thread-local
  [clock overrides](../crates/storage/src/clock.rs) do not control all
  [recovery threads](../crates/storage/src/cluster/runtime_map.rs) or Raft.
- Use the [bounded explorer](../crates/storage/src/bounded_explorer.rs) for
  small exhaustive schedules and `proptest` for longer generated traces.
  Require evidence that each intended boundary was reached. Save the actual
  events and seed, shrink by re-executing schedules, and replay from fresh
  state. A seed alone cannot reproduce a real process race.

**Exit gate.** Reproduce historical faults using deliberate test mutations,
including dropped cleanup responsibility and stale route acceptance. Show
that the corrected paths pass the same schedules. Measure replay stability,
coverage of fault combinations and cost per run before expanding to multiple
Raft authorities, independent clocks, broader transport faults or simulated
disk effects. Avoid a second implementation of the server.

**Pilot increment 1 (2026-12-28).** The existing
`versioned_direct_put_hands_transported_trailing_contention_to_recovery`
regression now starts with a committed prior value. It confirms a successful
overwrite after witness and primary apply while the trailing replica still
holds that prior value. The selected key uses the overwrite generation's
placement, and the committed segment is checked on a data PG distinct from its
metadata PG. A replacement frontend handle reads the current value
and both versions with their actual stored shard payloads through production
routes, commits a write whose bucket, object and data PGs avoid the affected
metadata PG (including a check of the actual written data PG) without draining
the pending command, then replays
the exact command through authorized recovery. This is a storage-level,
single-epoch baseline. The authority lease/epoch transition, concurrent
overwrite, automatic maintenance discovery, process restart, signed HTTP
replay and bounded schedule exploration remain the next pilot work.

## Further coverage and execution

- Extend the client model to conditionals, versioning and delete markers,
  then multipart completion, COPY and bucket drains. Check dependencies
  across keys explicitly. Give LIST separate ordering, continuation,
  visibility and quiescent pagination checks based on AWS evidence.
  Do not assume a single snapshot across keys or pages.
- In parallel, extend the [named crash matrix](multihost-followup-plan.md#53-named-crash-boundary-matrix)
  around shard persistence, publication, transfer and reclaim. Check capacity
  exhaustion and recovery headroom under [DUR-5](../guides/durable-storage.md#dur-5-capacity-exhaustion-safety-and-recovery-liveness).
  Keep SQLite reopen, process death and power loss as distinct experiments.
- Run the offline corpus and small deterministic regressions per change.
  Put longer generated histories and process faults in scheduled runs once
  their cost is known. Feed independent-host evidence into the existing
  [release gates](multihost-followup-plan.md#phase-6-multihost-release-gates).
  Record exact commands, bounds, results and remaining gaps at each milestone.
