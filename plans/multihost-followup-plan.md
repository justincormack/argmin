# Multihost Production Follow-up Plan

> Roadmap status: **Active** as of 2026-10-28. Refresh landed replacement and
> capability work, then define and execute the remaining outage/rejoin release
> gate; see [`plans/README.md`](README.md#active-plan-inventory).

Status: active

Started: 2026-08-05

Related documents:

- [completed multihost transition plan](completed/multihost-transition-plan.md)
- [permanent node replacement plan](permanent-node-replacement-plan.md)
- [static cluster configuration plan](completed/static-cluster-configuration-plan.md)
- [distributed correctness review, July 2026](completed/distributed-correctness-review-2026-07.md)
- [distributed correctness confidence review, July 2026](completed/distributed-correctness-confidence-review-2026-07.md)
- [control-plane authentication and identity plan](completed/control-plane-auth-identity-plan.md)
- [storage boundary compiler-enforcement plan](completed/storage-boundary-compiler-enforcement-plan.md)
- [immutable placement capacity weights](deferred/immutable-placement-capacity-weights.md)
- [production backpressure plan](production-backpressure-plan.md)
- [DeleteBucket reservation classification](deferred/delete-bucket-reservation-classification-plan.md)
- [versioned physical shard files option](deferred/versioned-physical-shard-files-option.md)

## Purpose

The completed multihost transition delivered the first production-shaped
static replicated deployment: node-aware EC placement, replicated metadata,
durable recovery and migration, authenticated Unix and TLS/TCP storage RPC,
three-node OpenRaft control plane, static cluster manifests, multiple
frontends, degraded EC reads, and a quantitative three-host outage/rejoin gate.

That plan also accumulated years of implementation history. This follow-up
contains only work that remains useful after the initial static multihost
milestone. It owns:

- residual distributed correctness boundaries that are still explicitly open;
- convergence and operational closeout exposed by long-running soaks;
- dynamic topology, node replacement, and storage expansion;
- replicated-mode production graduation and operator workflows; and
- independent evidence beyond implementation-shaped unit and soak tests.

Historical findings are not automatically current defects. Before implementing
an item inherited from either July review, revalidate it against the current
code and record the exact remaining mechanism. Closed clock, WAL, route-drain,
LIST, authentication, compact-history, and snapshot-executor findings must not
be reopened under their old descriptions.

## Completed Baseline

The following are baseline assumptions, not work for this plan:

- standalone uses `all-in-one`; replicated deployments use separate
  `frontend`, `storage-node`, and `control-plane` processes;
- replicated internal RPC is authenticated over Unix and TLS/TCP, with
  process-role authorization followed by server-local route capabilities;
- replicated control-plane state uses OpenRaft with fsync-before-ack WAL
  durability, bounded checkpoint/compaction, poison gating, linearized serving
  reads, and explicit authority-clock recovery;
- static topology and process identity are bound to durable state and peer
  traffic through the version-1 cluster manifest;
- metadata commands, pending-command recovery, retained routes, shard repair,
  payload backfill, and metadata-PG transfer have durable retry paths;
- frontends can start while PGs are Peering, and certified clean Peering reads
  plus EC reconstruction preserve available GET, HEAD, and LIST operations;
- the composed quantitative gate passed on three persistent-storage hosts with
  116 PGs, 256 retained route advances, three whole-host outage/rejoin cycles,
  multiple authenticated frontends, and bounded WAL/checkpoint I/O; and
- the storage capability plan's Phase 4 publisher typing is complete. Later
  capability phases are complementary hardening, not a reason to weaken or
  duplicate the multihost boundaries here.

## Scope And Principles

1. AWS S3 behavior remains the external contract. Distributed failure handling
   must not invent easier client-visible semantics.
2. A successful mutation response requires the declared durable evidence.
   Ambiguous outcomes are confirmed, never blindly replayed.
3. Route, epoch, subject, and operation authority must remain coupled to the
   storage effect. Historical recovery authority is narrower than serving
   authority.
4. Corruption or ambiguity is contained as narrowly as possible and remains
   operator-visible. Fail-closed must not become an avoidable whole-cluster
   outage.
5. Static configuration describes initial identity and topology. It cannot
   activate a dynamic topology change or silently recreate a lost node.
6. Colocation does not collapse trust or resource boundaries. Replicated
   frontend and storage roles remain separate processes even on one host.
7. Every stochastic failure found by a soak should acquire a deterministic
   regression at the narrowest production boundary that reproduces it.

Specialized plans continue to own their local implementation details. This
plan owns the multihost invariant and release gate that consumes them:

- capacity weights remain in the immutable placement-weight plan;
- compiler-enforced storage capabilities continue in their own phased plan;
- overload policy and quantitative admission behavior remain in the production
  backpressure plan;
- reservation classification is an optional optimization after durable bucket
  deletion converges; and
- generation-addressed physical shard files remain an evaluated layout option,
  not a prerequisite for physical-identity fencing.

## Phase 0: Fault Model And Executable Safety Case

Write one production fault model before adding dynamic replacement. It must
state:

- crash-stop and crash-recovery assumptions, including whether disk or VM
  rollback is supported;
- network loss, duplication, reordering, asymmetric partition, and unbounded
  delay behavior;
- wall-clock skew/step limits, monotonic-clock behavior across suspend, and the
  operational response when the bound is violated;
- rename, file/directory sync, torn-write, ENOSPC, EIO, and acknowledged-write
  assumptions for supported filesystems;
- corruption detection and repair boundaries for control metadata, PG metadata,
  and shard payloads;
- backup/restore rules for individual nodes and the cluster; and
- the authenticated non-Byzantine peer assumption, including stale but valid
  credentials and state.

Maintain an executable invariant register. Each invariant records its owner,
linearization point, durable evidence, fence, recovery action, metric, and
tests. At minimum:

| ID | Invariant | Current follow-up |
|---|---|---|
| M1 | A serving map descends from the current cluster identity and a linearized authority read. | Keep typed serving/diagnostic boundaries and refresh tests. |
| M2 | A PG mutation commits only while its exact route permit remains current. | Keep frame drain and commit-coupled route tests. |
| M3 | A successor cannot serve while an old primary or admitted old operation can commit. | Keep lease/skew and route-publication barriers. |
| M4 | A success response has the required durable publication proof and retains exact convergence work; retry can classify an ambiguous outcome. | Complete typed ambiguity audit and deterministic publication/recovery pilot. |
| M5 | Active state after migration descends from the last acknowledged metadata proof. | Strengthen and model proof ancestry. |
| M6 | Reclaim cannot delete a reachable or in-flight physical shard through an epoch alias. | Implement physical-identity fencing. |
| M7 | One damaged or ambiguous PG cannot silently affect unrelated PGs. | Add per-PG containment and repair state. |
| M8 | Raft responses imply vote/log durability and snapshots cannot mix generations. | Retain crash matrix and OpenRaft conformance. |
| M9 | Dynamic membership/topology changes are exact, authorized committed transitions. | Implement certified topology lifecycle. |
| M10 | Externally visible S3 histories satisfy the AWS contract under retries and failure. | Add independent history checking. |

Add a drift check requiring protocol changes to name affected invariants and
their tests. The register should live close enough to code that it is updated
with command, proof, lease, and durability changes rather than during a later
review.

For M4's replicated Direct PUT path, the owner is the object-PG command
publisher in `crates/storage/src/cluster/request_ops/metadata_commands.rs` and
the Direct PUT finisher in `crates/storage/src/cluster/payload_operations.rs`.
The serving-publication point is the primary's durable apply after the
deterministic off-primary witness has applied. The primary's durable
publication-start marker and exact pending command (epoch, PG, index and
checksum) retain responsibility for trailing apply and terminal cleanup. The
payload prerequisite remains all required shard writes and validated durable
acknowledgements. Route permits, primary lease expiry and command identity
checks fence stale applies; an ambiguous response is classified through exact
durable observation. The recovery worker must finish the retained command
before a later PG mutation can allocate a new index. This assumes authenticated
non-Byzantine nodes, supported durable storage and the documented clock/lease
bounds. The authority's pending-command recovery listing and the emitted
recovery admission/outcome events (including admission wait time) are the
operational signals for unfinished convergence.
`publication_model_exhausts_publisher_acknowledgement_loss_and_recovery`,
`publication_model_exhausts_outer_retry_budget_and_handoff_schedules`, and
`versioned_direct_put_hands_transported_trailing_contention_to_recovery` cover
the local publication and recovery boundaries. The deterministic pilot in
`distributed-correctness-testing-plan.md` must add route change, frontend loss,
payload retention and independent-PG evidence; those are not established by
the local publisher models.

### Phase 0 Exit Criteria

1. The supported fault model is documented and referenced by deployment docs.
2. Every invariant above names concrete implementation owners and tests.
3. Release gates distinguish unsupported rollback/corruption from supported
   recovery rather than silently assuming either.

## Phase 1: Residual Distributed Correctness

### 1.1 Fence Physical Shard Identity Across Epochs

Implemented 2026-12-19. The storage node and opened data PG select a shared
file registry. The shard key includes the index and selects one file across
all route epochs. Locked and unlocked reads, repair publication, backfill,
reclaim and scavenging use that registry. A conflict returns immediately,
leaving durable cleanup available for retry. No additional durable write or
sync is needed.

Current recovery rolls back incomplete batches before excluding an unavailable
owner. Retained recovery pins eligible reachable candidates before copying
any bytes, using storage RPC v42 `RetainedReadHandlesAcquire` and the same
connection for the historical read. The retained pin grants no active read
authority. Disconnect releases it. Restart requires fresh handles.

The v41 frames remain rejection fixtures. A delayed Unix read regression
checks that transport timeout disconnects the session while k surviving
shards still reconstruct the segment. A concurrent deletion on unused
parity during handle acquisition leaves both durable and queued repair empty.
With fewer than k survivors, active and retained acquisition conflicts
map to `503 SlowDown` and defer backfill. Unrelated deletion failures remain
hard errors.

Regression coverage includes both cross-epoch race orders, a busy second
candidate, parity protection during reconstruction, repair and deletion
against live pins, and store reopen. The Unix retained cleanup test exercises
an epoch 7 read against an epoch 9 deletion on the same file. The invariant
is recorded in [storage cluster invariants](../guides/storage-cluster-invariants.md).
Any future generation-addressed layout must preserve this exclusion.

### 1.2 Contain Recovery Failure Per PG

Revalidate the July `INT-2` concern against current pending-command recovery.
Identity and database-integrity failures remain fatal where safe isolation is
impossible, but a recoverable or quarantinable PG failure must not prevent
unrelated PGs on the storage node from serving and participating in repair.

- classify startup failures as process-fatal, PG-quarantinable, or automatic
  recovery;
- retain exact conflicting epoch/index/hash/digest evidence;
- publish the affected PG as non-serving without replacing cluster-wide route
  state with node-local payload health;
- provide a bounded repair/rejoin path and explicit operator status; and
- cover future-epoch pending evidence, corrupt metadata, missing payload,
  restart, and healthy-PG continuity.

An overnight 200-PG migration/failover soak at `71ed13d4` exposed one
containment gap at this boundary: a restarted primary reported a durable pending
command together with a lower-index later-epoch proof. The authority rejected
the whole heartbeat while the PG was still Active, allowing the node lease to
expire and moving all 200 PGs to Peering. Pending-command validation now retains
its exact historical-primary check but moves only the affected PG to Peering;
the node heartbeat and unrelated Active PGs remain live while replica
convergence validates the reset proof.

### 1.3 Make Peering Ancestry Explicit

Current exact proofs, transfer provenance, retained logs, and checkpoint
artifacts are substantially stronger than the July `CP6`/`CP7`/`CL6` baseline.
Audit the remaining cross-epoch acceptance paths and represent the result as a
typed `PeeringActivationProof` or equivalent that proves:

- source epoch, acting set, and authoritative proof identity;
- exact retained-log or checkpoint lineage to the destination proof;
- handling of abandoned/tombstoned commands;
- destination replica agreement and absence of unresolved pending commands;
- the fence epoch and transfer authorization used for any lower-index reset;
  and
- rejection of same-index forks, missing suffixes, stale certificates, and
  ordinary acting-set changes that bypass required transfer proof.

Wire retained-log catch-up and checkpoint-backed transfer only through that
constructor. Add generated schedules for partial replay, restart, source loss,
retry after import, and proof-floor reset.

### 1.4 Complete Typed Outcome Classification

Audit every mutating control-plane and storage RPC for three states:

- `ConfirmedApplied`;
- `ConfirmedNotApplied`; and
- `OutcomeUnknown`.

Transport connect/write/read errors must preserve whether dispatch could have
occurred. Only idempotent or explicitly confirmed-not-applied operations may be
automatically resubmitted. Checked clients must retain the exact target route,
request transcript, and signer across confirmation. Add compile-time or test
guardrails preventing a new ambiguous error from entering a generic retryable
class.

### Phase 1 Exit Criteria

1. Epoch aliases cannot evade physical read/delete fencing.
2. Supported PG-local damage does not disable unrelated PGs.
3. Every Active migration proof has explicit, testable ancestry.
4. No non-idempotent mutation retries an unknown outcome blindly.

## Phase 2: Cleanup And Background Convergence

### 2.1 Close DeleteBucket Attempt Convergence

Carry forward only the incomplete Phase 11 cleanup work:

- finish whole-operation retry boundaries for authorization plus begin-delete;
- make same-generation durable attempt state visible early enough that
  foreground requests and the background worker adopt rather than compete;
- prove progress through reservation wait, post-reservation object-PG drain,
  stream cleanup, final visibility, and `MarkBucketDeleting`;
- reconcile volatile begin/finalizer queues with durable rows after refresh and
  restart;
- add deterministic gates for refresh during begin, restart after drain,
  stale frontend after bucket recreation, and finalizer claim recovery; and
- close with repeated cleanup stress, route-change restart, and failover runs
  showing no HTTP 500, unexplained retry growth, or stale queue state.

Reservation classification optimization remains secondary. Do not weaken the
empty-bucket proof merely to shorten a retry.

### 2.2 Finish Background Admission Policy

- keep one process-local scheduler over repair, reclaim, lifecycle, stream
  cleanup, backfill, metadata checkpoint, and opportunistic scan work;
- preserve durable rows as truth and use volatile queues only as wake hints;
- retain urgent EC-risk work ahead of routine convergence;
- tune foreground-pressure thresholds and routine scan cadence from measured
  persistent-storage runs;
- ensure no worker performs hidden full-cluster scans outside the scheduler;
  and
- expose bounded queue, claim age, admission denial, retry, and completion
  metrics per work class.

### 2.3 Tune Metadata Checkpoint And History Retention

The bounded catalogue, checkpoint-plus-suffix transfer, compaction, and
storage-owned history floors are implemented. Remaining work is policy:

- measure retained checkpoint/log size across sustained migration and repair;
- define whether any extra historical candidates are retained for diagnostics
  or operator rollback, without promising unsupported rollback semantics;
- retain enough history for every durable transfer, backfill, payload, and
  pending-recovery reference; and
- prove references release and old history becomes reclaimable.

### Phase 2 Exit Criteria

1. Durable cleanup attempts converge independently of one HTTP request.
2. Background work remains bounded and makes progress under quiet capacity.
3. Checkpoint/log/history storage reaches a measured steady-state bound.

## Phase 3: Dynamic Topology, Replacement, And Expansion

Static manifests remain the initial identity and policy input. Runtime topology
changes require committed control-plane state and cannot activate through local
file edits.

### 3.1 Committed Topology Policy

- replicate active and prepared topology generation, canonical manifest digest,
  failure-domain policy, tolerance, node identities, and endpoint identities;
- use `PrepareTopologyPolicy`, authenticated per-node acknowledgements, and one
  committed `ActivateTopologyPolicy` transition;
- fence nodes whose local installed topology does not match the active or
  explicitly prepared digest; and
- preserve the old failure guarantee until every acting set and voter set
  satisfies the proposed one.

### 3.2 Certified Raft Membership Change

Serialize membership changes with topology activation. Before invoking native
OpenRaft membership change, commit an authorization bound to:

- topology generation and digest;
- exact source membership log ID and digest;
- exact target membership and ordered joint/final payload digests; and
- one unique transition identity.

Every native membership entry must consume the next authorized stage. Persist
in-progress state and a completed transition certificate through snapshots and
compaction. Unauthorized or mismatched committed membership is a fatal
replicated-state invariant violation. Test both activation/membership log
orders, leader change during joint consensus, cancellation before the first
stage, restart after each stage, and forged higher-index but uncertified
snapshots.

### 3.3 Automatic Unavailable-Node Placement Reconciliation

Temporary loss of a storage process must not require an operator to mutate every
affected PG before the cluster can use already-provisioned spare capacity. Once
the node's heartbeat lease and a configured failure grace period have expired,
one control-plane-owned reconciler should move affected PGs toward placements
that exclude the unavailable incarnation. This changes PG placement, not the
node's durable membership or identity. It supersedes the initial static
multihost rule that only a permanent `Out` transition triggers migration when
the committed topology already contains an eligible spare failure domain.

The 2026-08-25 four-host `2+1` Warp outage exposed the missing composition. The
authority expired the failed node and moved affected PGs to `Peering`, but no
production component submitted replacement acting sets: control-plane
diagnostics recorded zero acting-set mutations. Pending commands then retained
one blocked slot on affected PGs and foreground traffic progressively collapsed
into `SlowDown`. The multihost harness had hidden this gap by invoking the live
metadata-transfer administration command for its selected probe PG.

Implementation status (2026-08-26): the control-plane state-machine slice and
the first bounded production reconciliation worker are complete. Lease expiry
now persists the exact unavailable incarnation,
endpoint, lease deadline, and authority observation. The certified initial
topology also owns the EC shape, failure-domain identities and policy, failure
tolerance, and exact unavailable-replacement grace interval. A new replicated
compare-and-swap binds that evidence to the exact source PG and epoch, exact
proof-qualified surviving metadata route and process observation, policy-valid
Active spare process and placement, certified grace cutoff, predecessor
transition tip, and transition epoch. Its commit atomically records the durable
transition and converts the exact `Active` or already-`Peering` source route to
a source-authorized fenced `Peering` route. There is no preceding generic
`SetPgState` mutation, so a stale scan cannot fence a renewed incarnation or a
newer route when the exact begin compare-and-swap rejects.

The fence and transfer-install RPCs carry the exact transition PG, source epoch,
source acting set, destination acting set, and transition epoch. The state
machine rejects generic transfer mutations while a transition owns the PG and
rejects stale exact mutations after that transition is archived or superseded.
After transfer installation, one atomic readiness-and-activation command binds
every `k + m` destination's exact node incarnation, endpoint, live lease,
destination route, transition, topology, and authority time. It revalidates all
of that evidence in the activation compare-and-swap before changing the PG to
`Active`; no independently durable readiness token can be invalidated by the
heartbeat that would otherwise need to consume it. A same-incarnation lease
renewal invalidates an already-built command, and the worker must derive a new
atomic command from current evidence. State validation
retains the source route's proof floor, epoch, and imported provenance in route
history, binds source and destination transfer provenance to that reconstructed
history, and rejects coordinated transition evidence that no command could
produce.
Activation archives the completed tip into retained historical
dependency state; it no longer blocks a later ordinary placement change or a
CAS-bound successor transition. State v32 and command v20 seal the active and
retained lineage, readiness, certified placement policy, PG-local metadata log
epoch, and immutable state-v30 and command-v19 rejection evidence. Command v20 additionally seals the
post-grace completion fence that prevents survivor heartbeats from indefinitely
reactivating the old acting set; immutable command v19 remains rejection
evidence. A control-plane RPC v18 adds exact transition-bound fence and install
operations plus typed transient authority-clock wait responses, retaining the
complete v17 operation corpus as rejection evidence. A
control-plane-owned cursor examines at most 16 PGs per tick, commits the exact
certified transition before dispatch, and retains one exact transition identity
per PG through a fixed pool of four storage transfer workers.
Raft reconciliation derives both the begin command and the atomic
readiness-and-activation command while holding the same volatile-heartbeat
update gate used by heartbeat publication. The exact lease-bound CAS therefore
cannot be invalidated in the gap between reading a snapshot and submitting its
command; a renewal queued after derivation runs immediately after the command
has committed. This preserves exact lease equality rather than weakening the
authorization to accept a later, independently sampled lease. The sampled
authority time is also clamped to the gated snapshot's committed timestamp
high-water mark, so a preceding durable heartbeat cannot make the derived
command regress authority time. Direct Raft admin transition entry points use
the same gated derivation primitive.
Restart or authority failover rediscovers active durable transitions; repeated
manager polls cannot duplicate an in-flight transfer; stale completion cannot
activate a successor. Transfer and activation failures are deferred per PG so
one unavailable destination does not monopolize the global worker; explicit
durability, invariant, snapshot, and protocol failures quarantine only their
exact transition while scanning continues. The worker uses the existing
metadata-transfer path and activates only after every destination has supplied
current exact metadata proof and payload-write readiness. Historical payload
backfill, terminal dependency cleanup,
backpressure, maintenance modes, pre-install successor selection when a newly
chosen destination fails before route installation, expanded diagnostics, and
the multihost outage release gate remain to be implemented.

The 2026-08-26 four-host read-only outage exposed the next availability bound.
One failed actor affected 83 of 116 PGs. Recovery advanced the global cluster
epoch from 18 to 267: exactly one begin, one destination-install, and one
activation epoch for each affected PG. Because every global epoch requires
fresh storage-node map installation and current-epoch PG observations, a
capacity-one worker serializes recovery behind three whole-cluster heartbeat
rounds per PG. The cluster eventually recovered all 116 PGs, but served only a
progressively increasing subset for several minutes and returned transient 503
responses for the rest. Removing command-derivation races reduces retries but
does not remove this linear outage duration.

The batching experiment has been removed. It introduced durable staging stores,
large paged artifacts, evidence outboxes, actor-chain rollover, finalization
floors, and several new wire and snapshot formats without demonstrating faster
four-node outage recovery. Those mechanisms materially enlarged the crash and
authorization surface and repeatedly required new persistence protocols. They
are not part of the production design.

The current recovery path keeps singleton, exactly replayable control-plane
commands. Its latency work is deliberately operational rather than a new
durability layer:

- run at most four metadata transfers concurrently while retaining one owner
  for each `(PG, transition epoch)`;
- drain each transfer completion independently, without waiting for slower
  transfers in the same dispatch wave;
- submit payload-readiness completion as soon as the transfer worker confirms
  import, retain that exact process-local readiness owner across retryable
  activation lag, and do not repeat the metadata transfer;
- treat destination-route installation as an intermediate durable state, not
  proof of import: an installed transition without exact current-epoch
  destination observations re-enters the idempotent transfer path after
  response loss, authority failover, or process restart; a complete set of
  exact Peering observations carrying the installed transfer proof resumes at
  payload readiness instead;
- keep retries and fatal quarantine per PG so one unavailable destination does
  not monopolize discovery or completion; completion attempts are bounded by
  the four-work concurrency limit and select due PGs round-robin rather than
  repeatedly favoring the lowest PG IDs;
- scan at most 16 candidates per poll, refill every free worker slot, and retain
  a cursor so low-numbered or repeatedly failing PGs cannot starve later PGs;
  only a candidate-local race that advanced that cursor may continue scanning
  synchronously, while authority-wide transport, leadership, quorum, and clock
  failures enter bounded backoff even when candidate selection advanced the
  cursor;
- classify begin/poll retries through an explicit transient allowlist;
  non-transient I/O, remote state-machine failures, protocol failures, and
  invariant/durability failures fail-stop instead of looping;
- classify activation completion through the same explicit transient
  allowlist; quarantine definitive member-local failures and fail-stop
  authority-wide non-transient failures rather than retaining them as retries;
- keep a PG in `Peering` while any current or authenticated historical-primary
  pending-command evidence remains, and reject both completion and persisted
  snapshots that would combine that evidence with an `Active` route;
- expose in-flight depth, dispatch count, transfer latency and success,
  activation success, deferral, and fatal-block counters; and
- preserve exact singleton replay through response loss, authority failover,
  and process restart.

Do not reintroduce batching merely to reduce the apparent epoch count. First
measure the outage timeline from lease expiry through begin, metadata transfer,
destination installation, heartbeat observation, and activation. Batching may
be reconsidered only if those measurements show that replicated singleton
proposal throughput, rather than transfer, heartbeat, pending-command recovery,
or route refresh, is the dominant bound. Any later proposal starts as a new
design and must justify its persistence and authorization cost independently.

The performance gate is measured from the durable eligibility time, not from an
arbitrary benchmark start. Record `t_failure`, the failed lease deadline,
`t_eligible = lease_deadline + configured_grace`, and every singleton begin,
transfer, install, observation, and activation. All PGs without an unresolved
pending-command invariant should begin within one manager scan interval and
return to `Active` within the bounded transfer time plus two heartbeat/runtime-
map refresh intervals. Recovery must not remain at a few objects per second for
minutes after `t_eligible`. The four-host `2+1` Warp power-off test is the
release benchmark: exclude the failed host from Warp, cut one acting storage
node during GET and mixed workloads, and report transient responses, time to
first recovered affected object, time to 50/95/100 percent affected PGs active,
and steady degraded throughput. Any PG excluded by pending-command safety must
be named separately rather than hidden in the latency percentile.

The first implementation may use the committed static topology and the existing
metadata-transfer and payload-backfill primitives. It does not depend on adding
or removing nodes dynamically and is not capacity rebalancing. It must:

- select replacement actors deterministically from committed eligible nodes,
  failure-domain policy, current availability, and the exact source acting set.
  Selection must call the storage-owned placement operation defined by the
  immutable capacity-weight plan: use the retained derivation version and
  stable PG key to rank the complete committed weighted policy, then filter
  unavailable, already-acting, and failure-domain-conflicting nodes without
  renormalizing the transient eligible subset. The controller must not inspect
  weights, reconstruct placement nodes, reread the static manifest, or fall back
  to node-ID ordering;
- persist one idempotent transition identity containing the topology generation
  and digest, placement derivation version, source PG epoch/state/acting set,
  destination acting set, reason, and exact failure or planned-maintenance
  authorization;
- authorize an unplanned-outage transition with the unavailable node identity
  and incarnation, exact accepted lease/availability observation, and
  authority-clock grace cutoff;
- begin an unplanned migration only through one replicated control-plane
  compare-and-swap that verifies all transition fields are still current,
  authority time has crossed the exact grace cutoff, the observed incarnation
  has not renewed, no unexpired maintenance suppression covers it, and every
  destination remains eligible, then atomically records the transition and
  fences the source PG into `Peering`;
- begin a healthy-source `migrate-before-stop` transition only through a
  separately authorized compare-and-swap bound to the exact durable maintenance
  record, departing incarnation, topology, source PG, and destination, without
  pretending that its lease expired;
- reconcile affected PGs from a durable, cursor-based queue under one logical
  owner, with bounded concurrency, bytes in flight, retries, and per-node/PG
  fairness rather than issuing one global migration burst;
- fence the source route, reconstruct or transfer metadata from certified
  available replicas, and install the destination route as `Peering`;
- keep every destination PG in `Peering` until both the existing exact metadata
  proof is satisfied on its required destination replicas and every destination
  actor is leased, fenced to that route, and capable of accepting its assigned
  payload shard, so any new write can commit all `k + m` shards;
- retain the source placement in authenticated route history and copy or
  EC-reconstruct historical payload asynchronously after activation, without
  making outage duration proportional to the amount of stored payload;
- retain route history, pending-command recovery authority, reservations, and
  cleanup roots until every transition dependency has durably cleared;
- expose backlog depth, oldest age, active transitions, bytes, retry cause, and
  blocked PGs, and apply explicit admission backpressure when queued demand
  exceeds bounded worker capacity or remaining eligible failure-domain
  capacity falls below its configured safety minimum; and
- resume exactly after authority failover, process restart, response loss, or
  repeated unavailable/healthy observations without duplicating migration.

Published pending commands remain a separate correctness and availability
boundary. Reconciliation must first use the ordinary exact-command recovery
protocol against the surviving route. A source with a pending slot is not
eligible for metadata export, and a higher proof that cannot be linked to the
certified floor is not accepted merely to restore service. If the surviving
actors cannot prove one exact terminal command outcome, the PG remains fenced
and unavailable rather than introducing a second command-log persistence and
cleanup protocol inside outage recovery.

The September 2026 PG 12 case remains the required regression: a certified
floor at index 10, agreeing surviving actors at index 14, and an unmarked
primary slot at index 15. The singleton path must repeatedly attempt bounded
normal recovery without blocking unrelated PGs. It may proceed only after that
recovery establishes a source proof accepted by the existing metadata-transfer
invariants. A future fail-forward design for cases that fundamentally require
the lost actor is out of scope for this phase and requires a separate reviewed
plan; it must not be smuggled back as batching infrastructure.

Pending-command recovery scheduling is a separate latency bound. A failed PG
must not make other PGs wait through its ten-second command budget; use a small
fixed, persistent worker queue across discovery cycles, preserve per-PG single
flight, and rate limit repeated failures so outage recovery does not amplify
storage RPC load. Each task's retry floor starts at its own completion, not at
dispatch or completion of a worker wave. Fallback scans share the bound and cannot
block targeted discovery. A blocked PG must not delay another PG's retry or
newly discovered work. Rotate the target scan after the last dispatched PG so
continually reeligible low IDs cannot starve the tail, and admit due fallback
work before refilling target slots. Worker panic must fail-stop directly rather
than silently reducing pool capacity. Targeted and fallback workers share an
exact per-PG claim held through each attempt; fallback skips a claimed PG
before opening its recovery flight so it can reach other undiscovered work. A
scan that skipped any claim is incomplete and must retain a bounded fallback
retry even when its other PGs drained successfully; targeted discovery may
omit the skipped PG by then.

Deterministic replacement coverage must include multiple differently weighted
eligible spares and a changing availability subset. It must prove that retries,
authority failover, and subset changes preserve the ranking derived from the
complete committed policy and that the selected transition remains bound to the
exact topology generation, digest, derivation version, source acting set, and
availability evidence.

Queue discovery before the compare-and-swap is advisory and cancellable: a
renewed exact incarnation or changed topology/PG record invalidates that item
and requires recomputation. The compare-and-swap commit is the irreversible
boundary. Once it has durably recorded the transition and fenced the source PG,
recovery fails forward through the destination transition; a returning source
cannot cancel or revert it. Failure of a selected destination requires another
fenced successor transition rather than rollback to the stale source route.

Availability flapping must not cause automatic acting-set oscillation. A node
that returns becomes eligible for future placement only after its incarnation,
lease, local PG evidence, and retained history have been validated. Existing
PGs remain on their recovered placements until an explicit rebalance policy or
operator transition moves them, except for the maintenance-bound restoration
below; outage recovery itself is not implicit failback.

Planned maintenance follows the two modes defined in
[`temporary-write-availability.md`](../guides/temporary-write-availability.md).
Both use a durable record bound to a unique maintenance identity, topology
generation and digest, stable node identity, departing incarnation, mode,
authority-clock start/expiry, affected-PG source roots and progress cursor, and
operator authorization.

`migrate-before-stop` uses its healthy-source authorization to move current
placements before shutdown. It publishes a durable safe-to-stop result only
after every affected destination is `Active`, no current route requires the
node, and retained-placement evidence proves historical payload keeps at least
`k` readable shards without it. Completion does not move those PGs back.

`bounded-no-migration` suppresses only failure-driven CAS operations for its
exact departing incarnation and only before its authority-clock expiry. A
validated return before expiry clears the record without a placement change.
Expiry removes the suppression and enters ordinary automatic reconciliation.
If that reconciliation crossed its irreversible boundary before the node
returned, it must finish forward first. A validated return observation records
the exact returning incarnation, authenticated endpoint identity, accepted live
lease observation and deadline, and local PG-evidence generation and digest.
The same maintenance record then authorizes at most one controlled restoration
toward the recorded pre-maintenance acting set for each PG.

Restoration uses a new CAS that revalidates the return observation atomically:
the exact incarnation and endpoint remain current, its accepted lease is live
at authority time, and its PG evidence generation/digest remains accepted. The
CAS must also prove that the exact current PG is the unsuperseded terminal tip
of the maintenance outage-transition lineage, with no later operator intent or
unrelated recovery transition, and that topology and safety policy remain
unchanged. It then consumes that PG's restoration authority and fences the
restoration route into `Peering` in the same transaction. Any superseding
placement intent, even under the same topology and even if it later produces a
coincidentally matching route, permanently cancels the old maintenance record's
restoration authority for that PG. Restoration preserves all intermediate
route history and satisfies the same activation requirements as any placement
transition. This exception is maintenance intent, not general automatic
failback. Neither mode weakens lease fencing.

The multihost release gate must kill one acting storage host in a four-host
`2+1` deployment, without invoking any acting-set or metadata-transfer admin
command. It must target PGs that used the failed host, prove degraded reads from
the surviving `k` shards, observe deterministic replacement onto the spare,
and then sustain PUT, GET, HEAD, DELETE, multipart, and streamed-PUT traffic
after those PGs become writable. It must also prove that every affected PG is
eventually reconciled, and that a topology without a safe spare remains
degraded and retryable rather than activating an unsafe placement. Restart,
leader-failover, response-loss, and node-flapping variants must retain bounded
work and converge to the same placement.

Deterministic control-plane regressions must pause immediately before the
compare-and-swap and prove that exact-incarnation renewal, a changed topology
digest, and a changed source PG each reject the stale proposal without mutation.
A complementary regression must renew the source immediately after the commit
and prove the destination transition remains fenced and resumes after leader
restart. Activation tests must use one PG that serves both metadata and payload
placement and prove it remains `Peering` if either the metadata proof or
new-write destination readiness is incomplete. After both hold, a write must
still fail unless all `k + m` new shards commit, while a large historical
backfill may remain queued and old payload remains readable through retained
route history. Planned-maintenance tests must prove healthy-source migration
does not require lease expiry, an unexpired suppression rejects the automatic
CAS, return before expiry performs no migration, and return after an expired
transition completes one maintenance-bound restoration without dropping
intermediate history. Restoration regressions must pause immediately before its
CAS and prove return-lease expiry, endpoint/incarnation change, and changed PG
evidence each reject without mutation. A same-topology operator or unrelated
recovery transition after the outage chain must cancel restoration permanently,
rather than allowing the old maintenance record to override the newer intent.

**Historical payload backfill during primary loss (2026-12-18).** The
[storage outage trials](distributed-correctness-testing-plan.md#automatic-replacement-during-a-storage-only-outage)
exposed a dependency on the original data PG primary. The scanner deferred
the entire segment when it could not fetch the first retained acknowledgement.
The worker repeated that lookup during replanning.

Both paths now check the destination files and acknowledgements first.
When work remains and transport to the historical primary fails, read
the retained shards and verify the reconstructed stored segment against
the metadata CRC-64/NVME. Only then regenerate the missing destination
shards, including parity. The worker verifies the source again after
claiming durable work and reuses those bytes for encoding. It registers
the new acknowledgements and verifies the destination before completing
the claim. Schedule this fallback with zero assumed spare tolerance.
The ordinary path retains direct copies backed by historical acknowledgements.

The regression `backfill_recovers_while_historical_primary_is_offline`
uses an unavailable Unix socket throughout discovery and execution. It
checks that mismatched segment checksums fail and compares regenerated
acknowledgements with the originals.

#### Repeated spare replacement backfill claim (2026-12-18)

The [two-fault correctness trial](distributed-correctness-testing-plan.md#repeated-spare-replacements-on-one-cluster)
first replaced stopped node 0 with node 3, then restarted node 0 with its
intact disk and observed it readmitted without placement. It next stopped
node 1 and observed automatic replacement onto nodes 0, 2 and 3. The
28 recorded S3 attempts succeeded, the history was legal, and retained
shard bytes and acknowledgements matched. Nevertheless, a durable PG 0
`placed_segment_shard_backfills` claim remained on node 2 through the
120-second quiet observation and later validation. Its saved error names
a failed connection to stopped node 1 at an earlier placement epoch.
The claim persisted after the serving route excluded node 1, so autonomous
convergence was unconfirmed.

**Investigation and fix (2026-12-19).** The epoch 15 segment had a row
on node 2, PG 0's primary at epochs 39 and 41. After 27 attempts the
worker had released the lease for retry. At epoch 65 node 3 was primary
and node 2 was still acting. The worker counted and claimed work only
on node 3. The exact segment's three current files, acknowledgements
and reconstructed CRC matched, leaving a completed obligation on node 2.

New work still goes to the primary. The sweeper now counts and claims
durable work across active acting members and sends errors and completion
to the issuing disk under the current epoch and exact claim identity.
The worker checks current placement and repairs missing shards before
retiring a row. A change of epoch alone never discards work. Disks outside
the acting set are ineligible until they rejoin that PG.

`backfill_worker_drains_former_primary_after_second_replacement` covers
both healthy and degraded destinations with a returned disk. The Unix RPC
worker test also covers independent rows for the same segment on two
nodes. The two-fault trial retains its history and on-disk checks.

### 3.4 Node Replacement Ceremony

The [permanent node replacement plan](permanent-node-replacement-plan.md)
owns the implementation sequence for sections 3.1, 3.2, 3.4 and the
replacement operations in 3.6. Start with the fault model and inventory of
obligations on disks that never return. The intact-disk trials in 3.3 remain
controls. Require the [permanent-loss evidence](permanent-node-replacement-plan.md#definition-of-done)
for the Phase 3 and Phase 6 gates.

The current M4 primary and witness protocol needs a
[publication proof for every permitted loss set](permanent-node-replacement-plan.md#metadata-publication-under-domain-loss)
before claiming the configured tolerance. For storage recovery, distinguish
[unpublished staging](permanent-node-replacement-plan.md#decide-publication-before-reconstructing-staging)
from required content and prove that live references resolve to the
replacement [after another domain fails](permanent-node-replacement-plan.md#required-sequential-loss-regression).

Loss of established durable state is replacement, not initialization or path
relocation.

- allocate a fresh authority/storage incarnation;
- commit the exact old-to-new identity transition;
- fence the lost identity and stale credentials;
- add an authority as learner, catch it up, then promote it under the certified
  membership protocol;
- repair/backfill a replacement storage node before it becomes eligible for
  required acting-set responsibility; and
- reject empty-state startup under an established old identity.

Replacement must preserve quorum and at least `k` valid shards throughout the
declared failure-domain tolerance. Include lost authority disk, lost storage
disk, complete host loss, partial copied state, stale backup, and interrupted
replacement tests.

### 3.5 Storage Expansion And Rebalancing

- add nodes and disks first as non-serving prepared topology;
- use deterministic placement with immutable capacity weights once the
  separate weight plan is complete;
- create durable backfill/migration work from old to desired placement;
- activate each PG only after metadata proof and payload safety requirements
  hold;
- release old history and placement only after durable references clear; and
- support disk-to-host failure-domain evolution only through the committed
  topology protocol.

### 3.6 Operator API

Provide typed status, prepare, acknowledge, activate, replace, cancel, and
resume operations. Mutations are issued once; ambiguous outcomes use status and
transition identity for confirmation. Diagnostics expose blockers without raw
credentials or object identities.

### Phase 3 Exit Criteria

1. Membership cannot change without an exact committed authorization.
2. Lost state cannot be silently recreated under an old identity.
3. A lease-expired acting node is replaced automatically when committed spare
   capacity can restore the declared placement safely.
4. Replacement and expansion preserve the active failure-domain guarantee.
5. Every transition resumes safely after leader loss and restart.

## Phase 4: Replicated-Mode Production Graduation

### 4.1 Deployment Mode Selection

The experimental process, log, test, and wrapper labels have been removed.
The environment-only selector is now `ARGMIN_CONTROL_PLANE_RAFT_ENABLED`;
this naming cleanup does not complete production graduation.

Replace that selector with the validated deployment mode and static/dynamic
authority configuration. Standalone retains its single authority; replicated
mode always uses the replicated authority.

### 4.2 Keep OpenRaft Integration Auditable

- track the OpenRaft 0.10/1.0 stabilization path and review release changes
  before updating the pinned dependency;
- retain upstream-compatible log-store tests and Argmin's deliberately stricter
  restart/generation tests;
- preserve dedicated durability and CPU lanes for blocking WAL, snapshot,
  clone, decode, install, and retirement work; and
- require new async authority methods to pass the single-worker executor-
  progress regressions.

The existing executor-isolation implementation is baseline. This item prevents
regression; it is not a request to redesign the completed WAL lane.

The 2026-08-24 review upgraded the exact pin from 0.10.0-alpha.33 to
0.10.0-alpha.34. The relevant upstream changes make successful log-I/O
completion watermarks monotonic and move Raft ticks to a randomized,
fixed-origin `heartbeat_interval * 13 / 64` grid. Argmin's serialized WAL lane
already completes durability callbacks in order, while the upstream watermark
guard additionally protects initialization against out-of-order completions.
With Argmin's 250 ms heartbeat setting the new tick interval is 50 ms; this
preserves the 1.5-3 s election window and the explicit proposal-lease
confirmation margin.

The 2026-09-25 review upgraded the exact pin to 0.10.0-alpha.35. OpenRaft now
makes the entry payload an explicit `RaftTypeConfig` associated type, reports
the reason for leader forwarding, and distinguishes a pre-append routing
rejection from `LogEntryDiscarded`, whose commit result is unknown after a
leader change. Argmin binds its existing command/membership entry payload
explicitly, retries only `LeaseExpired` pre-append rejections under the
existing leader/log-tip proof, and maps discarded entries to the existing
unconfirmed-result reconciliation path rather than resubmitting them.
`LastMembershipLogIdMismatch` and `CommittedLeaderIdMismatch` are likewise
unconfirmed because OpenRaft can raise either while flattening an already
committed joint configuration; only `LastLogIdMismatch` is unconditionally a
pre-append rejection. The
release also shares concurrent read-index heartbeats and includes election,
replication-clock, flush-ordering, and snapshot-overflow corrections; the
existing quorum and durability regressions remain the acceptance boundary.
Because pre-release deployments do not support binary or durable-state
upgrade, this dependency boundary advances peer RPC to v4, restart artifacts
to v6, and WAL frames to v2. Exact v3/v5/v1 evidence is retained and rejected;
the unchanged transport record, TLS ALPN, WAL file header, and restart sentinel
keep their independent versions.

The 2026-10-12 review upgraded the exact pin to 0.10.0-alpha.37. Alpha.36 fixes
heartbeat-output draining and resets a leadership-transfer target's active
replication backoff. Alpha.37 backs off replication streams that make no
progress, backs off snapshot transfer after repeated network failures, and
orders same-instant linearizable-read acknowledgements by heartbeat round.
The release also adds opt-in eager replication scheduling, optional unbounded
metric waits, a replication-backoff reset trigger, and less restrictive async
runtime traits. Argmin retains the default non-eager scheduling policy and the
default leadership-transfer backoff reset. Review of the exact alpha.35 to
alpha.37 source delta found no change to the OpenRaft vote, log-id, membership,
stored-membership, entry, or snapshot metadata values encoded by Argmin. The
peer RPC v4, restart artifact v6, and WAL frame v2 therefore remain current;
their byte-exact aggregate tests are the format acceptance boundary.

The 2026-11-12 review upgrades the exact pin from alpha.37 to stable 0.10.0,
including the matching runtime/macros crates and required quorum-set update.
The adapter explicitly retains majority membership and uses the new membership
payload parameter and non-write-voter iterator. AppendEntries now carries the
matched log position or the exact conflict log ID and optional ordered follower
log samples. Vote and pre-vote requests carry the optional authorizing leader
vote, preserving the upstream protection against a delayed transfer overriding
a newer leader's lease. These peer-only grammar changes advance peer RPC to v5;
the v4 writer's existing exact fingerprint is retained with its captured bytes
as rejection evidence. Shared leader IDs, votes, entries, majority memberships,
and snapshot metadata retain their encoded values, so restart artifact v6 and
WAL frame v2 remain current. Transport framing, authentication envelope v1,
and Raft TLS ALPN are unchanged. The stable release also requires a restarted
leader to win a higher-term election, so heartbeat renewal must wait for the
previous term's lease horizon to expire before durably rebinding it. It can also
complete intersecting membership changes with one entry. Restart, membership,
durability, and exact-format tests
remain the acceptance boundary; no old-format reader is introduced.

The 2026-12-13 review upgrades the exact pin from 0.10.0 to 0.10.2,
including the matching macros and Tokio runtime crates. The intervening releases
replace periodic ticking with independent election and heartbeat deadlines,
batch state-machine application, and fix replication recovery, initialization
flush ordering, and snapshot acknowledgement durability. Production already
sets election and heartbeat controls separately; relaxed reads remain explicitly
disabled so the committed-log read barrier and follower apply policy are retained.

OpenRaft now retains heartbeat, vote, pre-vote, and transfer RPCs until the
transport returns, and drains stopped replication streams. Our Unix and TLS
transports enforce the smaller of the configured RPC timeout and soft TTL over
the complete exchange. The default sequential append stream uses those same
bounded calls; a regression test checks that finite inputs deliver their replies,
terminate, and allow reuse of the network instance. Existing stalled-peer,
deadline, leadership, restart, and durability tests remain acceptance checks.
The adapter needs no source-API conversion. Peer v5, restart v6, and WAL frame v2
retain their exact fixtures and encodings; no format advancement or compatibility
reader is introduced. The dependency update also removes OpenRaft's chrono tree.

### 4.3 Complete Operational Metrics And Resource Bounds

- add bounded runtime counters for storage RPC connection, session, admission,
  pre-auth byte, queue-wait, and saturation pressure so the multihost
  quantitative gate does not rely on log heuristics;
- alert on pending-command age, proof mismatch, PG quarantine, route-refresh
  failure, checkpoint/WAL poison, topology mismatch, and clock fences;
- retain bounded flight records around epoch, membership, transfer, and
  recovery decisions; and
- prove diagnostics remain available under ordinary worker saturation.

### 4.4 Credential And Certificate Lifecycle

Define an operational rotation procedure for symmetric RPC credentials, leaf
certificates, and trust roots. The initial contract may use staged rolling
restarts rather than online reload, but it must prove overlap windows, signer
selection, stale credential rejection, topology identity stability, and no
period where a quorum or required storage path has incompatible trust. Secret
distribution remains external to the manifest; ambient public roots are never
silently added.

### 4.5 Recovery And Restore Operations

Document and test full-cluster restart, authority quorum loss/recovery,
supported backup/restore, stale-backup rejection, clock-fence recovery, and
operator-visible handling of unrecoverable PGs. Recovery CLI operations remain
explicit and authenticated; they must not become autonomous safety overrides.

### Phase 4 Exit Criteria

1. Replicated mode has no experimental selection or naming dependency.
2. Resource pressure is quantitatively observable and bounded.
3. Credential and certificate rotation is documented and repeatable.
4. Supported operational recovery drills are documented and repeatable.

## Phase 5: Independent Correctness Evidence

The [distributed correctness testing plan](distributed-correctness-testing-plan.md)
owns independent execution of the history checker, real-process workloads
and simulation pilot. Start with the checker in 5.2 while production recovery
work continues. The scope below describes the longer-term release evidence.

### 5.1 Deterministic Distributed Simulator

Build a test-only virtual scheduler around existing authority, node-client,
clock, and store boundaries. Validate a single-authority pilot before expanding
to three authorities, three storage nodes, two frontends, and two PGs. Add a
spare for replacement cases. Generate shrinkable schedules containing:

- message drop, duplicate, reorder, delay, asymmetric partition, and reconnect;
- independent wall and monotonic clocks;
- process crash/restart at named durability points;
- short/torn writes, ENOSPC, EIO, and lost sync outcomes within the declared
  fault model; and
- S3 mutations, route changes, repair, reclaim, and membership transitions.

The oracle must be independent. Calling the same production apply function for
both system and model is differential testing, not a correctness model. Persist
every failing seed as a regression corpus entry.

### 5.2 Black-Box S3 History Checker

Record invocation, response, request identity and key/version for concurrent
PUT, GET, HEAD, DELETE, COPY, conditionals, multipart, versioning, bucket
deletion, and listing.
Correlate route epoch, node and durable command identity separately for
diagnosis where available. The checker must work without those internals.

Check per-key histories against a small model. LIST checks the AWS-compatible
contract actually established by differential tests: ordering, continuation,
completed-before-invocation visibility where AWS guarantees it, and complete
quiescent pagination. Do not impose a request-wide linearization point across
independent keys when AWS does not.

### 5.3 Named Crash-Boundary Matrix

Add token-scoped pause points and kill a real process after each durability
boundary for:

- shard write/fsync/rename/directory sync and metadata publication;
- pending command insertion, each replica apply/ack, terminal cleanup, and
  compaction;
- transfer fence, export, import, replay, proof publication, and activation;
- reclaim claim, physical delete, metadata removal, and claim release;
- Raft WAL append/fsync, checkpoint publication, compaction, and response; and
- runtime configuration persist, route publication, permit acquisition,
  durable mutation, and response.

Each point must state whether restart completes, retries, quarantines, or
requires operator repair.

For metadata-command fanout, the matrix must enforce the publication and retry
contract in `guides/metadata-command-stream.md`: pre-dispatch rejection remains
abortable; the deterministic off-primary witness precedes primary publication;
confirmed or transport-ambiguous dispatch to either enters irrevocable
convergence; trailing replicas converge that exact command through a bounded,
deduplicated worker handoff; and no retryable S3 response is emitted after
witness dispatch. Cover witness and primary apply, every trailing-replica
position, each response-loss boundary, persistent replica outage, reservation
expiry during convergence, request-budget expiry before and after publication,
process restart, route transition, terminal cleanup, and loss of the publishing
primary plus its coordinator. Assert the request worker is released after
confirmed publication, the exact epoch/index/checksum survives every replay,
and the retained slot is not cleaned before all replicas converge. Run the same
cases through embedded and authenticated Unix/TCP clients so transport
classification cannot silently change the contract.

At the transport boundary, distinguish authenticated Unix and TLS/TCP
`NotSent` connection failures from post-commit response loss, malformed
payloads, and response-authentication rejection (`MayHaveApplied`). Exercise
one absolute confirmation deadline across admission, connect, write, read, and
state observation, including scheduler delay immediately before a retry.

### 5.4 Network And Process Nemesis

Add a bounded proxy/fault transport for asymmetric partition, response loss,
delay, partial frame, and slow-drip injection. Run continuous client traffic and
history checking while stopping, killing, partitioning, restarting, and
changing routes. Keep deterministic proxy scenarios in CI; reserve broad
randomized combinations for nightly and pre-release runs.

### 5.5 Small Formal Models

Model Argmin protocols that Raft does not solve:

- lease expiry, operation permits, deposed primary, and successor activation;
- Peering, proof ancestry, retained-log catch-up, and Active transition;
- shard durability, read handles, physical deletion, and reclaim; and
- cross-PG bucket drain and deletion.

Use TLA+, Stateright, or an equivalent test-only model. Model the Raft adapter
contract rather than reimplementing Raft.

The [bounded model-checking plan](bounded-model-checking-plan.md)
uses the selected storage-owned explorer for pending-command lifecycle and
historical bug detection before expanding into publication and payload ownership.
Its completion does not replace this phase's lease/transition and reclaim
model requirements or its implementation-level evidence.

### 5.6 Online Detection And Bounded Repair

- compare metadata proofs/digests across acting replicas periodically;
- run bounded SQLite integrity checks and shard checksum scrubs;
- expose exact per-PG quarantine evidence and safe repair progress;
- report why Peering cannot converge;
- detect timestamp jumps, serving deadlines outside policy, stale mutation
  rejection, old pending commands, retained-history growth, and poison; and
- ensure every detector has a bounded cost and cannot create scan
  amplification.

### Phase 5 Exit Criteria

1. Generated schedules shrink and persist deterministic regressions.
2. Black-box histories are checked independently of implementation state.
3. Every load-bearing durability sequence has a process crash test.
4. At least the lease/transition and reclaim protocols have small formal models.

## Phase 6: Multihost Release Gates

The existing three-host authenticated functional and quantitative gate remains
the baseline. Extend evidence without weakening that gate.

### Per Change

- formatting, warning-clean clippy, workspace nextest, boundary checks, and
  relevant UAT;
- fixed-seed invariant/property regressions;
- focused crash tests for changed durability boundaries; and
- invariant-register updates for protocol changes.

### Nightly

- thousands of deterministic simulator seeds with retained traces;
- concurrent black-box history checking with process/network faults;
- release-build authenticated multihost S3 workloads;
- 116+ PG and large retained-history/checkpoint/WAL cases; and
- long cleanup, repair, backfill, and metadata-transfer convergence runs.

### Pre-release

- run the complete supported deployment matrix: standalone restart/persistence,
  local replicated appliance mode across independent disk failure domains, and
  multihost replicated mode across host failure domains;
- for local replicated appliance mode, lose and restore every storage/authority
  disk in turn, including the current Raft leader's disk, and prove repair plus
  voter catch-up before restored service;
- use a fourth host as an independent client/supervisor so all three service
  hosts can be failed or partitioned without losing the harness;
- test asymmetric and complete network partitions, process kill, host reboot or
  power loss, storage-node and authority replacement, quorum loss/recovery, and
  full-cluster restart;
- run independent clocks, filesystems, and durability devices;
- inject ENOSPC, EIO, corruption, and power-loss-shaped disk outcomes under the
  declared fault model;
- run millions-of-object and sustained route/repair/reclaim churn workloads;
- include storage RPC pressure counters in the quantitative assertions; and
- require zero unexplained invariant violations, proof mismatches,
  quarantines, acknowledged-write loss, duplicate conditional success, or
  listing omission.

Every stochastic failure retains the exact smoke, iteration, process logs,
flight recorder, metrics, topology, and client history. A release blocker is
not closed by increasing a timeout without establishing the violated timing or
progress contract.

## Recommended Order

1. Complete Phase 0 and the physical-shard fence in Phase 1.
2. Close DeleteBucket/background convergence and add storage RPC pressure
   metrics while current soaks continue.
3. Use the independent history checker on real processes and then on focused
   deterministic schedules. The checker can start in parallel with items 1–2.
4. Implement automatic unavailable-node placement reconciliation using the
   existing transfer and backfill primitives.
5. Implement committed topology, membership authorization, and permanent node
   replacement.
6. Add fourth-host network/hard-failure drills and replacement release gates.
7. Perform replicated-mode naming/configuration graduation only after the
   supported operational gates are repeatable.

## Plan Completion Criteria

This follow-up is complete when:

1. the executable safety case has no unowned invariant;
2. physical shard fencing, PG containment, proof ancestry, and outcome
   classification are closed;
3. cleanup and all durable background work converge under route churn and
   restart;
4. temporary node loss automatically uses committed spare capacity where safe,
   while authority/storage replacement and topology expansion are committed,
   resumable, and failure-domain safe;
5. replicated mode no longer depends on experimental configuration or naming;
6. deterministic simulation, black-box history checking, crash matrices, and
   formal models provide independent evidence; and
7. pre-release multihost gates pass with independent hosts, clocks, networks,
   and durability devices under continuous S3 traffic.

## Source Reconciliation

Carried forward from the completed multihost plan:

- incomplete Phase 11 cleanup/runtime-state convergence;
- physical shard identity fencing (implemented in §1.1);
- background admission and historical checkpoint policy tuning;
- dynamic topology, membership, replacement, and expansion;
- automatic unavailable-node PG reconciliation onto committed spare capacity;
- Raft production naming/configuration graduation;
- storage RPC pressure metrics and hard-failure multihost gates.

Carried forward from the July reviews because the recommendation remains
valuable even where individual findings were later fixed:

- explicit fault model and executable invariant register;
- per-PG containment and proof ancestry;
- typed applied/not-applied/unknown outcomes;
- deterministic simulator, independent history checker, named crash matrix,
  network nemesis, formal models, and online invariant detection.

Not carried as open findings:

- DCC-1 route/mutation atomicity, DCC-2 clock/lease bounds, DCC-3 LIST caps,
  and DCC-4 release invariant checks;
- the pre-WAL Raft durability, automatic-election, artifact, poison, and peer-
  authentication findings;
- the old full-history/heartbeat write-amplification and whole-map refresh
  design; and
- findings whose mechanism was replaced by typed authenticated RPC, scoped
  serving-map reads, explicit clock recovery, or checkpoint/WAL isolation.

Those remain useful historical explanations in the archived documents, but
their original severity and code references are not current implementation
status.
