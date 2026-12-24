# Permanent node replacement

Roadmap status **Next** · Proposed 2026-12-24 · Implementation pending

This plan owns the implementation of permanent replacement for replicated
clusters under [multihost Phase 3](multihost-followup-plan.md#phase-3-dynamic-topology-replacement-and-expansion).
The multihost plan owns the production release decision. Proposed command and
state names below describe contracts. They are not available operator commands.

## Outcome and scope

An operator with a surviving quorum can replace a lost storage disk, a lost
authority voter, or all affected roles on one lost host. The lost disks can
remain disconnected forever. The cluster restores the declared placement,
redundancy and membership, preserves acknowledged S3 operations, and can
restart from the resulting state. A stale process or recovered disk cannot
resume under the retired identity.

| Situation | Action |
| --- | --- |
| Process outage with an intact disk | Continue automatic spare substitution and validated rejoin under [Phase 3.3](multihost-followup-plan.md#33-automatic-unavailable-node-placement-reconciliation). Lease expiry alone never declares permanent loss. |
| Complete durable state moved to a new path | Use the identity checks in the [configuration guide](../guides/configuration.md). |
| Established state missing, partial or rolled back | Quarantine it. Require explicit replacement against the surviving authority. |
| Quorum lost or authoritative metadata ancestry missing | Stop the affected transition and expose the missing evidence. The separate [restore procedure](multihost-followup-plan.md#45-recovery-and-restore-operations) owns disaster recovery. |
| Fewer than k valid independent shards for reachable content | Preserve surviving copies and block the affected PG. Never manufacture an empty object or declare repair complete. |

The first implementation keeps the same cluster, PG count, EC shape, voter
count at completion, failure-domain level and tolerance. A spare may keep a
recovered PG. Replacement restores capacity without implicit failback. General
expansion, weight changes, policy upgrades, arbitrary rebalancing and
standalone authority recovery are separate work. No new S3 API is required.

## Starting point and gaps

- [Static configuration](../crates/argmin-s3/src/static_cluster_config.rs)
  and [local state](../crates/argmin-s3/src/static_cluster_state.rs) bind
  initialization and startup to a manifest. The [initial topology](../crates/storage/src/static_topology.rs)
  and [control snapshot](../crates/storage/src/control_plane.rs) certify
  bootstrap. Implement an authoritative successor, including restart after
  the bootstrap manifest is obsolete.
- The outage reconciler already fences individual PG transitions and transfers
  metadata. Its destination belongs to provisioned topology. A blank disk
  needs restricted installation and recovery authority before it can serve.
- [Shard maintenance](../crates/storage/src/cluster/shard_maintenance.rs)
  can recover historical bytes and drain work from former primaries still
  acting. A permanently absent disk cannot supply a claim or negative proof
  that its queue was empty. [Physical file exclusion](../guides/storage-cluster-invariants.md)
  protects local files across epochs. Remote identity retirement is separate.
  Today both retained reads and [lease narrowing](../crates/storage/src/cluster/request_ops/leased_object_snapshot.rs)
  select owners from the segment's recorded placement epoch. Copying bytes
  alone leaves live references pointing at retired owners.
- [Raft administration](../crates/storage/src/control_plane_raft.rs) exposes
  learner addition and voter replacement but rejects static peer
  reconfiguration. Preserve that rejection until the certified path is
  complete. Follow the [membership design](completed/multihost-transition-plan.md)
  for wrapper state, log ordering and snapshot validation.

## Safety contract and first deliverable

Before enabling mutation, finish the [Phase 0 fault model](multihost-followup-plan.md#phase-0-fault-model-and-executable-safety-case)
for permanent loss. Record supported durable writes and directory sync,
network partitions and delayed work, restart, maximum clock skew and suspend,
disk rollback detection, stale authenticated peers and correlated host loss.
Assume authenticated non-Byzantine processes. A time bound that cannot be
established blocks the corresponding lease fence. A fresh local directory
cannot establish whether an identity previously existed.

Add the following to the executable invariant register and
[bounded model work](bounded-model-checking-plan.md). Each row needs a
production owner, durable evidence, observable blocker and a regression.

| Property | Decision point and evidence | Failure response |
| --- | --- | --- |
| Identity uniqueness (M1–M3, M9) | Commit one transition ID against exact source identities and active topology. Persist a monotonic retirement record. | Reject reuse, mismatched retry and stale grants. |
| Exclusive effects (M2, M3, M6) | Drain admitted operations and prove old serving grants expired or revoked before conflicting effects. Check authority again at publication. | Keep successor non-serving. |
| Acknowledged history (M4, M5) | Verify the destination descends from the last acknowledged command proof and resolve pending outcomes. | Quarantine the PG on ambiguity. |
| Payload preservation (M4–M6) | Prove live references resolve to enough verified indices under every permitted loss set. Pin the same placement for leases and reads. | Preserve old references and resume repair. |
| Recovery ownership (M4, M7) | Every outstanding obligation has a surviving owner, a deterministic rediscovery proof or a terminal receipt. | Block retirement if evidence exists only on the lost disk. |
| Certified membership (M8, M9) | Match every applied membership entry and snapshot to one certified log prefix. | Reject invalid installation. Stop an authority that already applied an unauthorized membership. |
| S3 continuity (M7, M10) | Check independent histories through failures and retries, including unrelated PGs. | Retain the failing schedule and add a deterministic regression. |

Model two PGs, a lost source, an optional spare, a prepared target, a stale
return and a leader change. Include a second loss after recovery. Separately
model membership order and obligation transfer. Explore duplicate and reordered messages, crashes
on both sides of durable decisions and interrupted cancellation. Check
progress under fair retries with stable quorum, capacity and valid sources.
Include negative controls that remove a fence, drop a pending obligation,
omit placement resolution, acknowledge with too few witnesses, cancel an
accepted write, accept stale evidence or omit a joint stage. Each must produce a witness.
Record phase-specific coverage and turn counterexamples into production tests.

## 1. Replicate topology and replacement intent

### Identity and records

- Define typed cluster-scoped replacement IDs, durable node identities,
  installation incarnations, endpoint and credential identities, and
  generation counters. Keep process heartbeat incarnations, authority terms,
  PG route epochs and the cluster topology generation distinct. Allocate fresh
  storage and Raft node IDs for lost state. Never recycle an old numeric ID into
  a retained route. A logical host label may survive only with explicit new
  role bindings.
- Store active and prepared canonical manifests and their generation and
  digest. Include membership and endpoint identities, stable host and disk
  domains, failure tolerance, eligibility, placement derivation version and
  credential references. Keep secrets external. Validate canonical ordering,
  uniqueness, nonzero IDs, monotonicity, bounds and overflow deterministically.
- Store one in-flight replacement per cluster initially. Bind request digest,
  authenticated operator identity, exact old and new roles, expected source
  generation and digest, cluster epoch, target manifest, membership proof,
  phase, fence evidence, preparation acknowledgements, affected PG inventory,
  progress and terminal result. Persist completed outcomes for retry and a
  durable non-reuse rule after compaction. Bound record size using indexed
  pages, counts and digests for large inventories.
- Derive the initial certified head from the validated bootstrap topology and
  membership. Disallow dynamic replacement on uncertified configurations.
  Serialize topology edits, maintenance restoration, operator PG moves and
  outage reconciliation where they conflict. Unrelated PGs must continue.
  Revalidate source records at commit and recompute stale plans.

### Commands and state transitions

Implement typed commands in [control_plane_command.rs](../crates/storage/src/control_plane_command.rs)
and deterministic validation in [control_plane.rs](../crates/storage/src/control_plane.rs).
The leader gathers observations. Apply uses committed inputs only. Persist
each decision before reporting success. The same ID and request return
current progress. Reuse with different parameters is a conflict.

| Phase | Required action and durable result |
| --- | --- |
| Proposed | Read the current authoritative topology, membership, routes, loss evidence and capacity. Produce a dry run with all blockers. No serving change. |
| Prepared | Commit `PrepareTopologyPolicy` against the exact active generation and digest. Reserve identities and the transition, keep the current policy active and initialize a fresh acknowledgement set. |
| Installing | Admit scoped bootstrap only. Commit each `AcknowledgePreparedTopology` against the authenticated principal, installation, generation and digest. Verify the new disk or learner is prepared. |
| Fencing | Commit the permanent exclusion decision against the exact old identity. Stop fresh grants and persist proof of expiry or drain of prior grants. Record affected PG roots. |
| Recovering | Execute the applicable storage and membership stages below. Persist exact stage receipts, refresh changed PG evidence and retry unfinished work. |
| Activating | Commit `ActivateTopologyPolicy` once all required proofs match. Atomically install the next generation, membership certificate, route eligibility and cluster epoch. |
| Retiring | Verify old references, credentials, queues and history dependencies independently. Release eligible state and record completion. Keep permanent stale-identity rejection. |

Cancel only before irreversible exclusion, PG handoff or native membership
dispatch. Revoke preparation capabilities and prove abandoned installations
cannot serve. After the first irreversible decision resume forward, including
through a new authorized successor if the destination fails. Never undo a
committed PG move by restoring an old route. Distinguish an activation that
committed but lost its response from an uncommitted proposal.

### Admission and failure domains

- Extend [operator administration](../crates/storage/src/control_plane_operator_admin.rs),
  heartbeat, runtime-map distribution, storage RPC authentication, Raft peer
  transport and frontend refresh to bind the relevant generation, digest and
  exact node identity. Verify at connection, grant, renewal and effect time.
  Invalidate cached clients, open sessions, queued work and stale endpoints.
  Historical lookup must retain placement data without restoring serving rights.
- Provide a join-only path authenticated by the surviving cluster, bound to the
  exact prepared role, destination and transition. Persist local identity and
  installed manifest durably before acknowledgement. Reopening partial state
  resumes only the same authorized installation. Reject missing, copied,
  mixed, retired and stale state via normal startup and initialization.
  Prove a joining node cannot bootstrap a second cluster or issue serving maps.
- A prepared target may import, verify and report only authorized recovery
  state. Keep the current serving set until the successor is safe, or the PG
  in Peering if it cannot serve. If intermediate topology is necessary, commit
  an explicit generation including the joining role as non-serving and the
  departing role as fenced. Every reference must resolve under the policy in
  force at that stage. Do not require the lost member to acknowledge its removal.
- Recheck the [configured domains](../guides/configuration.md) for every PG,
  spare selection and intermediate voter configuration. For tolerance f,
  enforce distinct required domains, m ≥ f and at least 2f + 1 final voters.
  Verify a majority of each side of joint consensus and at least k valid
  shard indices under the declared domain-loss cases. Count correlated losses
  together. Treat a failed domain as consuming the fault budget. Report
  degraded availability until redundancy is restored. Never silently weaken
  the policy or assume an additional independent failure is tolerable.
- At activation require installed acknowledgements for all participating
  destination storage nodes and voters. Reject pending membership changes,
  stale PG evidence and incompatible digests. Complete the previous generation
  lease and symmetric-skew barrier before exposing new serving authority.
  Retained source metadata remains available to restricted recovery.

### Metadata publication under domain loss

Apply the configured tolerance to metadata independently of payload EC and
Raft membership. For every permitted set of up to f failed domains, removing
those domains must leave durable, discoverable evidence from which recovery
can reproduce every acknowledged mutation, its ordering and dependencies.
Include bucket and object PGs, placement bindings, pending outcomes and
cleanup ownership. A digest without the command or recoverable state is
insufficient. Evidence must distinguish an acknowledged result from a
tentative apply, or ensure that any indistinguishable accepted command must
finish forward with the same result.

- Audit [metadata publication](../crates/storage/src/cluster/request_ops/metadata_commands.rs),
  early success, replay and outcome confirmation. The current deterministic
  off-primary witness plus primary can cover one domain loss only when they
  occupy distinct policy domains and the surviving evidence suffices. Node
  count or lowest node ID alone cannot establish independence.
- For full-copy replication require the primary and at least f independent
  off-primary witnesses in distinct policy domains at the success boundary.
  Select witnesses deterministically from the certified placement. Persist
  exact command identity, replayable prefix or checkpoint ancestry and
  binding publication evidence before exposing success. Generalize apply
  ordering, publication-start handling, pending recovery, transfer and
  consistent retry classification together. Keep all required payload
  acknowledgements as a separate prerequisite.
- Reject unsupported policies at bootstrap, prepare and activation. Gate
  each publication on actual durable evidence even when placement is valid.
  If the policy cannot be met, withhold success, preserve ambiguous outcomes
  and use existing retry semantics. A later replacement cannot repair a
  missing witness retrospectively. Verify pre-existing heads before admitting
  replacement. Preserve evidence during migration and compaction, and
  restore the full witness guarantee before declaring recovery complete.
- For f = 2, pause trailing apply and lose the primary and first witness
  together immediately after success. A third independent copy must recover
  the exact acknowledged head, including after restart and compaction. With
  only two durable copies the success path must be unreachable. Also inject
  loss before primary publication and test retries against tentative evidence.
  Enumerate every permitted loss set for both f = 1 and f = 2, including
  colocated nodes, and measure publication latency and sync costs separately.

**Exit gate** — differential command replay on single-authority and replicated
state machines agrees on common semantics. Restart, snapshot installation,
duplicate acknowledgements and conflicting generations cannot activate an
unprepared node. A storage-only replacement can use an unchanged certified
voter set. Voter changes remain disabled until section 3 passes.

## 2. Replace storage with membership unchanged

### Determine what the lost disk owned

Build an inventory from surviving metadata, committed route history, command
dependencies and replicated transfer evidence. Include PGs where the node is
a former primary, historical payload owner, spare, transfer participant or
cleanup owner even if no current route mentions it. Cover bucket and object
PGs and the separate data PGs named by their records. Review every durable
table against the [storage ledger](../guides/storage-format-ledger.md) and
[durability inventory](../guides/durable-storage.md). Record for each table
whether it is replicated, reconstructible, strictly local or requires new
surviving evidence. Add a drift test for unclassified durable state.

| Obligation | Required recovery or proof before retirement |
| --- | --- |
| PG identity, metadata checkpoint, log, digest, counters and receipts | Verify source ancestry, checkpoint plus contiguous suffix, destination identity and matching canonical state. Preserve version and generation high-water marks. |
| Pending command, publication-start marker, route dependencies and reference pages | Resolve the exact epoch, PG, index and checksum through witnesses and terminal evidence. Finish trailing apply and cleanup. A missing primary cannot imply abandonment. |
| Live objects and versions, accepted multipart parts and required stream segments | Resolve each placement, preserve exact stored bytes and encryption and integrity metadata, then publish a verified successor binding. |
| Unresolved publication or staging | Recover the exact decision and protect possible inputs. Never infer cancellation from missing shards. |
| Proven cancelled or abandoned staging | Fence writers and retain cleanup responsibility for all possible writes. No reconstruction threshold applies. |
| Generation and bucket-write reservations, drains, stream aborts and cancellation | Recover the owner or prove the corresponding terminal outcome. Finish release exactly once without deleting a published or pending generation. |
| Payload and multipart reclaim, bucket deletion outcomes and finalizers, lifecycle claims | Transfer outstanding logical work, invalidate old claim authority and preserve completed outcomes. Prove cleanup on surviving disks. Account separately for inaccessible retired media. |
| Shard repair and backfill queues, including former primaries | Recompute required destinations from authoritative references. Reissue missing work under surviving ownership. Retire duplicate work only after current placement verification. |
| Shard acknowledgements, write revocations and scavenger observations | Validate destination files and acknowledgements independently. Preserve exclusions against late writes. Rebuild local observations against current reachability before deletion. |
| Retained routes, transfer proofs, pins and leases | Keep history until all durable consumers release it. Expire or drain volatile authority. A route change alone cannot complete an obligation. |

For each class, document how recovery works **without reading the lost disk**.
If the only evidence needed for correctness currently lives there, first
change the originating publication protocol to retain a surviving witness
or make rediscovery deterministic. Measure the added write and sync cost.
Block unsupported loss cases explicitly until this is proven. Never claim
physical erasure of unreachable media. Record custody and disposal separately.

Persist the inventory source proof, progress cursor, outstanding counts and
per-page completion evidence. Bind each scan to a stable metadata cut and
consume later mutations through a proved log suffix or repeat under a final
fence. A cursor is scheduling state. Validate completeness again before
retirement. Acquire successor responsibility durably before releasing an old
owner. Fence stale completion and error reports by exact work identity and
claim generation. Test a crash between each of these writes.

### Decide publication before reconstructing staging

[Payload writes](../crates/storage/src/cluster/payload_operations.rs) issue
shards incrementally. Classify each generation or segment using its exact
reservation, upload or session, command and owner proof. Follow the
[cleanup ownership contract](completed/durable-generation-cleanup-ownership.md).

1. **Preserve content.** Published references and accepted commands required
   to finish forward retain their inputs, including acknowledged multipart
   parts before object completion. Require k verified indices or another
   proven complete source to reconstruct. Block on missing required bytes.
2. **Resolve uncertainty.** Inspect authoritative pending slots, witnesses,
   receipts and reference pages across current and retained owners. Protect
   possible inputs while a writer has a valid grant or a commit can still
   win. A lost caller, expired heartbeat, missing local row or fewer than k
   shards proves nothing about publication. If surviving evidence cannot
   resolve the outcome, block that obligation and report the missing proof.
3. **Cancel and clean.** Prove the exact reservation was revoked or expired
   under its publication cutoff, or commit an authorized abort. Exclude
   delayed writes and acknowledgement publication through revocations,
   grant expiry with skew bounds and admitted-effect drain. Serialize the
   terminal cancellation or release with pending command installation in
   the owning PG. Require proof that no accepted command or reachable
   reference still requires those bytes. If publication won, return to
   preservation. Persist the cancellation decision and durable cleanup
   ownership before dropping the reservation or its placement history.
4. Clean all possible original and prepared destinations, including writes
   with lost replies. Check physical aliases and live pins before unlink.
   Finish exact generation and bucket reservation release idempotently.
   Zero through k−1 written shards are valid cleanup cases. Never enqueue
   reconstruction for proven cleanup-only bytes, even if k or more exist.

Crash before the first write, after each shard write and before its ack,
at pending installation, after cancellation and during release. Test Direct
PUT, stream append and multipart part replacement. Require bounded cleanup
without a returning caller or disk, no leaked reservations, and no deletion
of a prior committed part or an accepted but unconfirmed publication.

### Publish a durable successor placement

Use a replicated, authenticated placement binding for each moved segment.
Keep the original reference immutable. The binding gives its effective
locations independently of the original acting set. Do not redirect an
entire node or epoch to a new address.

1. Key by cluster, data PG, original placement epoch, segment key and
   generation, EC shape and immutable integrity identity. Store the exact
   shard-index mapping to destination node installations, target route
   proof, verified size and checksum evidence, replacement ID, monotonic
   binding revision and previous revision digest. Validate shared references
   and reject conflicting identities. Persist versioned pages on surviving
   replicas with a committed per-PG root and completeness proof. Include the
   root, revisions and recovery dependencies in snapshots, transfer and
   restart validation. The root and pages obey the metadata loss rule above.
2. Stage a complete successor under restricted grants. Verify every assigned
   index and acknowledgement, including copies already on spares. Protect
   copied files from scavenging. At a fenced cut, compare the prior binding,
   inventory, live reference set and target route proofs. Publish the root
   with the eligible route in one committed decision, or gate visibility on
   a common activation certificate. Incomplete pages never authorize reads.
   Before that decision retain the old binding. Afterwards recover forward
   from the new one. Resolve lost responses by exact transition and revision.
3. Provide one typed resolver returning the effective placement and a proof
   bound to the admitted map, generation and revision. Authenticate the
   committed root and validate page membership on local and RPC paths.
   Only proven absence of a binding permits original placement lookup.
   Reject missing pages, stale revisions and digest mismatches. A subsequent
   replacement compares against the current revision and publishes a direct
   mapping from the same original key, without requiring a chain of old maps.
4. Use that resolver before broad lease selection and narrowing, shard
   handle acquisition, full, range, part and copy reads, historical
   inspection, repair and backfill. Carry the same revision through owner
   selection, lease, read and publication. Drain prior readers or retain
   their exact pinned locations through release. On a stale proof reacquire
   the snapshot and leases together. Never combine owners from one revision
   with handles from another. Preserve distinct active and retained grants.
5. Reclaim, abort, scavenging and delayed repair must check the same binding
   and reachability under the effect fence. Keep explicit cleanup records for
   superseded and abandoned copies. Delete only recorded physical targets
   no longer shared by a live binding, pending command or reader. Never
   translate an old delete into deletion of a live successor. Final logical
   reclaim must also cover the current locations.
6. Teach history discovery and compaction to distinguish original reference
   keys from route dependencies. Release an old route only after a complete
   reference scan proves every surviving consumer has a self-contained
   binding or is terminal, old grants and pins drained, and cleanup and
   transfer no longer need that route. Keep the binding until the final
   reference, lease and cleanup dependency are gone. Test restart after
   source history removal and interrupted binding garbage collection.

### Transfer, verify and activate each PG

1. Reuse the singleton transition and bounded worker in
   [Phase 3.3](multihost-followup-plan.md#33-automatic-unavailable-node-placement-reconciliation).
   Bind the source route, epoch, expected metadata head, destination members,
   topology and replacement ID. Resolve races with spare activation,
   maintenance return and other transfers before committing the handoff.
2. Stop old primary grants, drain effects and fence delayed publication.
   Verify the surviving proof includes every acknowledged mutation, including
   publication with unfinished trailing replication under the configured
   [metadata loss rule](#metadata-publication-under-domain-loss).
   Resolve current and historical pending slots before activation. Reject
   divergent equal-index histories and uncertain ancestry.
3. Install PG state under the new durable identity. Verify the imported
   checkpoint, log suffix, digest, receipts and dependencies on every required
   replica. Persist install receipts and require fresh destination observations.
   Retry import idempotently after response loss. A stale receipt cannot
   certify a later route.
4. For content classified for preservation, permit scoped reads without relying on
   the original payload primary. Pin each recovery candidate set using the
   cross-epoch file registry. Copy verified shards or reconstruct from k
   distinct valid indices. Publish under the destination fence, verify size,
   CRC-64/NVME, stored segment integrity and durable acknowledgement, and
   revalidate generation and placement. Keep migration work open until
   the [successor binding](#publish-a-durable-successor-placement) is committed.
5. Handle writes during copying through catch-up and a final fenced recheck.
   Invalidate stale evidence on overwrite, delete, multipart completion,
   cancellation or route change. Defer contention, including a read-handle
   deletion conflict. Preserve the existing S3 error mapping. Never schedule
   repair solely from contention or a transport timeout.
6. Where a spare already restored the PG, verify that route and leave it in
   place unless an explicit safe move is required. For new required owners,
   prove all assigned metadata and payload are ready before serving. Separate
   recovery eligibility from serving eligibility so the existing active-only
   repair worker cannot deadlock preparation.
7. At the serving switch, compare the exact evidence with the current head.
   Publish eligible routes and their binding roots under the same decision.
   Defer stale proofs and fail closed on corruption. Preserve prior references
   through cleanup. A failed PG must expose its blocker while unrelated PGs
   continue on valid routes.

**Exit gate** — lose a storage disk permanently with and without a provisioned
spare. Restore full EC placement on independent domains, drain all required
work and restart without the lost disk. Repeat after a primary move and with
an obligation whose only queue entry was on the lost disk. Demonstrate safe
refusal for missing non-reconstructible evidence.

### Required sequential-loss regression

Write an EC 2+1 object on A/B/C and retain its original reference. Permanently
lose A and replace it with D. Before validation reads, prove the current
binding resolves the three indices to B/C/D with matching bytes and durable
acks. Complete retirement, release eligible source history, compact and
restart. Keep A offline. Now lose B. Disable further repair for the observation
and require successful GET, range GET and source copy reads using C and D
alone. Use a healthy destination PG for copy so destination write admission
is independent. Verify exact bytes and lease and handle ownership on both. No spare,
old route lookup or read-triggered backfill may mask the result.

Repeat with an outstanding pre-switch reader, an overwritten version and an
accepted multipart part. Race stale reclaim against activation. Restore B or
repair onto a fresh owner, verify full redundancy again, then delete the
last reference and prove cleanup reaches D and releases the binding. Run a
negative control using only the original A/B/C placement. It must expose
only C after the second loss and fail the read assertion. Cover the schedule
in the model, Unix RPC tests and a real-process trial.

## 3. Replace an authority voter

Implement a single leader coordinator around
[Raft administration](../crates/storage/src/control_plane_raft.rs),
[wrapper apply](../crates/storage/src/control_plane_raft/state_machine.rs),
[durable restart](../crates/storage/src/control_plane_raft_durability.rs)
and [peer bootstrap](../crates/storage/src/control_plane_raft_peer_bootstrap.rs).
Keep native membership operations private to this path. Preserve static
configuration rejection for unauthorized callers.

1. Prove a live source majority. Prepare the fresh Raft ID, durable directory,
   authenticated peer endpoint and role under committed topology. Permit
   only the authorized learner to join the existing cluster. Fence the lost
   installation without pretending it has left the committed voter set.
   Keep the old quorum calculation until consensus changes it.
2. Commit `AuthorizeRaftMembershipChange` in wrapper state before native
   dispatch. Bind one authorization ID to the replacement, active policy
   generation and digest, exact source membership log ID (term, node, index)
   and digest, target voter and learner identities and ordered canonical
   payload digests. Cover learner addition and removal as well as joint and
   final voter entries. Audit the pinned OpenRaft version for the actual
   entry sequence, automatic completion, in-flight proposals and retries.
3. Add the learner and prove durable snapshot and log catch-up through a
   recorded committed index. Validate its topology acknowledgement, vote and
   log persistence and readiness before promotion. A failed learner cannot
   vote or serve. Authorize the exact voter swap through joint consensus.
   Verify quorum for both sides, transfer leadership when needed and remove
   the old node including any residual learner binding.
4. Except for separately verified index-zero bootstrap, each committed native
   membership entry must consume the next authorized stage. Validate the
   current certified head, policy and payload, then atomically advance stage
   progress, full membership log ID, digest and selected certificate. A
   mismatched committed native entry poisons the authority. It cannot be
   treated as an ordinary rejected application command.
5. Serialize activation and authorization. Reject activation while a change
   is pending. Compare expected membership against applied `StoredMembership`
   at the same log prefix before pure control-plane apply. A mismatch advances
   only the applied cursor. If activation wins first, revalidate authorization
   against the new generation. Never rely on a leader-local mutex for safety.
6. On leader change inspect applied progress and outstanding native entries
   before dispatch. Resume only the remaining authorized stages. Cancellation
   needs the unchanged source head and proof no native stage can still commit.
   After joint entry complete the authorized final stage or remain blocked.
7. Persist pending authorization, ordered progress, completed transition
   certificate and a single selector for the certified membership head.
   Validate `SnapshotMeta.last_membership` against that selected record on
   build, cached reuse, receipt, install, compaction and restart. Reject stale
   certificates and higher-index uncertified memberships before mutation.
   Restart discovery and peer routing must use the resulting committed set.

**Exit gate** — replace a failed voter of a three-voter cluster with a fresh
learner. Test leader failure at every stage, both activation orderings,
snapshot catch-up, compaction during joint consensus and return of the old
voter. Prove no two disjoint authorities can serve and no empty old identity
can initialize. Refuse replacement without a surviving majority.

## 4. Combine host replacement and operator controls

- Group all lost roles by actual failure domain. One parent operation records
  per-role identities, dependencies and progress. Check quorum and readable
  payload before any action. Preserve independent role credentials, paths,
  processes and admission budgets on colocated replacements.
- For a lost host with both roles, reserve a valid destination and restore
  authority redundancy first where possible. Continue safe spare recovery in
  parallel. Serialize policy activation with voter changes. Prove each
  intermediate configuration, including partial installation and a second
  failure. Complete only after both roles and the retirement audit pass.
- Add typed operator client, service, authenticated RPC and CLI support for
  inspect/dry-run, prepare, installation acknowledgement, replace, status,
  resume, eligible cancellation and activation. Derive acknowledgements from
  authenticated installed state. Keep join, operator and serving capabilities
  separate. Bind authorization to cluster, operation, role and exact proposal.
- Report the request ID, source and target generations, certified membership
  head, stage, fence deadlines, readiness by role, PG counts, outstanding work
  by class, last progress, next retry and actionable typed blockers. Return
  the same status after duplicate submissions and leadership changes. On
  timeout query by ID before further mutation. Provide machine-readable
  results and distinguish blocked, retrying, rejected and completed.
- Bound scan pages, bytes, concurrency, RPC deadlines, memory, disk headroom
  and retries. Use fair scheduling and backoff. Reserve progress capacity for
  quorum, heartbeat, recovery and cleanup. Expose stage latencies, age of
  oldest obligation, retry reasons, stale admission rejections and remaining
  degraded PGs. Keep high-cardinality IDs in scoped diagnostics and omit
  credentials, raw object keys and payloads.
- Update [configuration](../guides/configuration.md), the operator runbook,
  deployment tooling and [storage invariants](../guides/storage-cluster-invariants.md).
  Document healthy maintenance versus loss declaration, prerequisites,
  expected evidence at each step, credential provisioning and revocation,
  abandoned installation cleanup, media disposal, stale disk quarantine,
  restart and escalation when progress is impossible.

## 5. Format, testing and release gates

Apply these requirements in each implementation slice. Keep the operator path
disabled until all of its dependencies are enforced.

### Persistence and compatibility

Inventory changes to binding roots and pages, witness evidence, topology text, control commands, runtime maps, operator
and storage RPC, authenticated bindings, Raft peer messages, wrapper snapshots,
restart artifacts, local identity records and PG data. Follow the
[format ledger](../guides/storage-format-ledger.md) for every affected owner
and containing format. Bump incompatible versions, retain frozen predecessors,
add exact-current fixtures and reject old, future, truncated and mixed inputs
before mutation. No implicit migration or mixed-version operation. Keep durable
state and directory updates crash-safe and prove compaction retains all live
references. Check ordinary write costs and recovery under pressure against
the existing baseline.

### Required evidence

| Layer | Cases and assertions |
| --- | --- |
| Deterministic state machines | Exhaust valid and invalid phase edges, ID replay, stale source and target, simultaneous proposals, generation overflow, conflicting acknowledgements, cancellation, target loss and unrelated PG progress. |
| Identity and transport | Test static startup, initialization, prepared join, clock violations, partitioned old leader, delayed authenticated frames, pooled sessions, stale maps, stale backup, mixed identity files and intact old media at a reused endpoint. |
| Storage | Lose primary, witness, data owner and former primary separately. Cover multipart, versioning, encrypted payloads, Direct PUT cancellation, reclaim, bucket deletion and a pending command across topology change. Exercise k, fewer than k, unavailable original primary, corrupt shards and recovery contention. |
| Raft | Inject failure before and after authorization, learner import, each native stage, activation and snapshot publication. Include a higher-index uncertified snapshot, stale head selector, duplicate dispatch, no quorum and restart from compacted state. |
| Crash durability | Kill each participant before and after every durable transition, acknowledgement and response. Inject ENOSPC, EIO, dropped replies and torn local installation. Restart with no leader-local memory and the old disk absent. |
| Process and host | Lose storage only, authority only and a combined host. Repeat on the same cluster with fresh disks, then attempt stale returns. Exercise spare and no-spare placement, stable and transferred leadership, idle and concurrent S3 traffic. |

Extend [s3-history](../crates/s3-history/README.md) and the
[distributed testing plan](distributed-correctness-testing-plan.md#repeated-spare-replacements-on-one-cluster)
with a permanent-loss mode. Keep `history-spare` and `history-spare-cycles`
as intact-disk controls. Persist pre-fault inventory, source identities and
hashes, operation history, topology decisions, applied membership evidence,
crash point, logs, counters and post-restart disk inspection for each trial.
Run the fourth-host hard-loss and partition drills from the
[multihost gates](multihost-followup-plan.md#phase-6-multihost-release-gates).

### Definition of done

Require all of the following before marking the work complete.

1. Before validation reads or manual repair, observe the current certified
   voter set, stable matching PG replicas, no routes requiring retired roles
   and full intended EC placement. For EC 2+1 verify all three original shard
   hashes, matching sizes and CRC-64/NVME acknowledgements at current locations.
   For concurrent writes compare each surviving generation with its own
   expected data. Verify placement independently of the serving read path.
   Then pass the [sequential-loss regression](#required-sequential-loss-regression),
   publication loss-set tests and incomplete staging cancellation tests.
2. No outstanding replacement work, orphan claims, unresolved publication,
   stranded cleanup or unaccounted historical dependencies remain. Show
   bounded history and durable queue growth across successive replacements.
   Include a quiet interval and full restart with the lost disks absent.
3. Every acknowledged operation is preserved. The independent checker accepts
   S3 histories, retries and ambiguous outcomes. Observe no unexpected HTTP
   500, unsafe success, premature data loss or unexplained whole-cluster stall.
4. Measure time from loss declaration through fencing, quorum restoration,
   PG readiness, full redundancy and retirement. Set and record per-stage
   budgets before release trials. A missed deadline retains evidence and an
   open finding. Foreground reads must never be required to drive progress.
5. Publish model results, deterministic regressions, process and host trial
   artifacts, runbook and measured costs. Run formatting, all-target
   all-feature Clippy with warnings denied, storage boundary checks and the
   full local nextest suite in repository order. Update the roadmap and
   multihost release gate with the evidence and remaining limitations.
