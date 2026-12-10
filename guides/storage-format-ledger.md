<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Internal Storage Format Ledger

Status: normative and current. Update this guide whenever an internal durable, wire,
authentication, digest, configuration, or nested format changes.

The engineering rules for changing formats live in
[`versioning.md`](versioning.md). The historical ownership, containment, and baseline
implementation work is archived in
[`storage-format-baseline-and-containment-plan.md`](../plans/completed/storage-format-baseline-and-containment-plan.md).
Future migration and mixed-version support is tracked separately in
[`storage-upgrade-versioning-plan.md`](../plans/storage-upgrade-versioning-plan.md).
The physical artifact inventory, sync/rename ordering, acknowledgement boundaries,
and crash-recovery rules live in [`durable-storage.md`](durable-storage.md).

This ledger records the exact-current format vector, each owning crate, containing-format
dependencies, and the immutable evidence retained for current and rejected versions. It does not
authorize compatibility readers: the repository currently supports one exact format vector at a
time.

## Pre-activation Custody Checkpoint — 2026-11-08

The reviewed pending-index, protection-discovery and complete-context custody
foundations are checkpointed together before production activation. At this
checkpoint the format vector was PG schema **12**, canonical state **10**, checkpoint **8**,
applied command **13**, storage RPC **36** and abandoned-command record **2**.
The schema-12 catalogue, pending-index literals, RPC-36 composites and private
command-context V1 evidence below are frozen at this checkpoint. Subsequent
incompatible changes require the affected version advances and append-only evidence;
these are no longer uncommitted candidate formats.

The subsequent RPC-v37 correction below supersedes the frame version. The
historical-recovery correction below advances the PG schema to 13.

Production pending-slot indexes and discovery are live, but complete-context
command encoding, owner-creating application and accepted/uncertain frontend
custody are not activated. The context preparation APIs grant neither acceptance
nor physical cleanup authority. Checkpoint size/transfer limits remain a
separate follow-up, not a cleanup-ownership activation prerequisite.

### Candidate stream introduction preparation carrier — 2026-11-27

`storage_rpc/complete_stream_introduction.rs` introduces the independently
versioned `SINQ`/`SINR` V1 candidate payload grammar. Candidate frame kind **197**
(`StagingStreamIntroductionPrepare`) now selects it only through the test-gated
admitted receiver; production returns UnsupportedOperation. Storage RPC remains
**37**, with no durable/schema change. The receiver parks exactly one preparation
under its original primary-session guard; the owning sender retains the validated
command, request/response identity, exact session and shortened deadlines.
The candidate installation continuation below now consumes those owners.
Framing alone returns untrusted borrowed complete-command bytes, not authority.

The request includes the settled-route V1 subject/cutoff, length-bounded logical
creation inputs, optional cleanup deadline, length-bounded exact precondition,
and canonical creation reservation proof. Logical inputs and precondition each
have a 2 MiB cap; the aggregate adds their length fields, route, deadline and proof
overhead. The response binds SHA-256 of the entire request and complete command,
plus a non-extending absolute cutoff. The receiver must independently enforce
its own admitted deadline and validate command/context correspondence.

The immutable 7,510-byte composite in
`storage_rpc/testdata/stream_introduction_v1_state_v10_sse_s3_v5_sse_c_v7.hex`
contains ten length-prefixed request/reply pairs: SSE-S3 V5 and SSE-C V7 crossed
with unchecked/absent/live/delete-marker PUT and exact UploadPart preconditions.
The raw metadata layouts use the current canonical-state V10 field contract;
the preparation payload has its own V1 marker rather than a state wrapper.
Response command bodies are deliberately opaque framing specimens, not valid
installation evidence. Decoded-corpus SHA-256:
`f9cafe132666351866e77035b91aacd40baefe954170b0c666b213c1eee6542c`.
Existing Direct PUT introduction and stream-creation specimens are unchanged.

The appended
`storage_rpc/testdata/stream_introduction_rpc_v37_payload_v1_command_v14_context_v1.hex`
pins four exact outer frames: PUT/UploadPart request and successful reply with
complete applied-command V14/context V1 bodies. The test decodes the preserved
command specimens, checks exact request correspondence, then independently
compares complete frame bytes. The concatenated decoded frames total **3,963**
bytes, SHA-256
`dce15447409ad254b5325c61ae1e9e9074f620b4ace31f6d18349f1aa09c6777`.
These are metadata-only format specimens, not evidence of remote installation.
Frontend-only authorization, same-session continuation and the per-kind aggregate
request cap include kind 197; frame-admission tests pin exact-cap acceptance and
cap-plus-one rejection. The preceding ten-pair opaque-body corpus is unchanged.

### Candidate stream introduction installation continuation — 2026-11-27

Candidate kind **198**, `StagingStreamIntroductionInstall`, uses the independently
versioned **SIIQ V1** grammar: node/PG/epoch, followed by the SHA-256 digests of
the exact parked preparation request and response. Its fixed **86-byte** request
contains no independently supplied command or renewed deadline. A **38-byte**
**SIIC V1** confirmation binds SHA-256 of the complete installation request.
The digests are descriptive lookup evidence, not authority outside the original
admitted primary session. Receiver installation mutates the same retained holder.
Production dispatch rejects this test-selected operation.

Storage RPC remains **37**; command/context and durable formats are unchanged.
The literal grammar/confirmation tests independently pin purpose tags, version,
field order and digests. Exact RPC-v37/SIIQ-v1/SIIC-v1 outer-frame evidence is
appended separately from every preparation and predecessor corpus in
`crates/storage/src/storage_rpc/testdata/stream_introduction_install_rpc_v37_payload_v1.hex`:
234 decoded bytes, SHA-256
`17cdfa202ab28498d73b13d7efecb17d3b01ba4afd4c3177126178612d10d658`
(concatenated request then response frames, excluding labels). Tests reject
truncation, trailing bytes, zero epoch, unknown grammar versions, crossed
confirmations and frame-cap overflow. This is installation evidence only, not
remote publication/apply or live frontend selection.

### Candidate held stream-introduction contender inspection — 2026-11-30

RPC V37 kind **200** (`StagingStreamIntroductionContender`) selects a
frontend-only, test-gated scope. It reuses the fixed V1 route/deadline request
used by settled-prefix inspection and the existing complete pending response
grammar. The authenticated operation distinguishes a checked contender reply
from a generic pending response; no durable encoding or predecessor grammar
changes. The original current primary section is required. Before returning
an ordinary stream abort, the receiver verifies its retained owner and
creation-proof responsibility in the same SQLite snapshot.

`storage_rpc/testdata/stream_introduction_contender_rpc_v37.hex` appends literal
frame evidence for a request, empty result, occupied result with each
publication flag, and rejection. The occupied bodies are framing specimens,
not metadata commands. The concatenated decoded frames are 386 bytes,
SHA-256 `f7c603b73905fe5719d2750dabe821cadeb3012e7a8d2d7f0cabe35ed02c58c7`.
Generic pending frames and earlier corpora are unchanged.

### Candidate reported UploadPart abort inspection

RPC V37 kind **203** (`StagingReportedPartAbortInspect`) is a frontend-only,
test-selected read. The 90-byte V1 request appends the exact complete-command
SHA-256 to the existing V1 node/PG/epoch/deadline/topology tuple. A successful
38-byte reply is `RPAI`, little-endian version 1 and SHA-256 of the whole
request. Success means the requested command still occupies the slot and the
receiver validated ordinary UploadPart owner custody in its pending snapshot.
Neither a generic pending reply nor a proof-free PUT abort can supply this
confirmation. The operation cannot inspect or certify an already-retired slot.

`storage_rpc/testdata/reported_part_abort_inspection_rpc_v37_v1.hex` pins the
exact request and success frames, 238 decoded bytes, aggregate SHA-256
`3ba246c1f8792ef156d703bed005871faafe39dfc6c0a0e35e04611ecbd81012`.
No predecessor frame, durable format or RPC envelope grammar changed.

### Candidate retired UploadPart cleanup custody inspection

RPC V37 kind **204** (`StagingRetiredPartCleanupInspect`) reuses the
`RTIR` V1 request and `RTOK` V1 response bodies on a distinct authenticated
frontend-only read operation. Success confirms the exact applied source-bound
cleanup, an empty pending slot and indexes, and its retained finalizer custody
in the held primary section. It is not a slot-removal or release receipt. The
existing mutating retirement kind and its predecessors remain unchanged.

`storage_rpc/testdata/retired_part_cleanup_inspection_rpc_v37_v1.hex` pins
the request and success frames, 305 decoded bytes, aggregate SHA-256
`97d7cf1a2e96d0ea1b03ced7c79589e54b5c6245533d537c8c3c0ec955848bbb`.
These are framing specimens; the source-bound eligibility checks are exercised
separately against real persisted commands and owners.

### Candidate Peering UploadPart abandonment inspection

RPC V37 kind **205** (`StagingPeeringAbandonmentInspect`) selects independent
preflight V1 framing: old replica prefix, nested APCQ V1 destination route and
exact source bytes. Success is a V1 confirmation bound by SHA-256 to the whole
request. It does not certify nomination, install a successor, or alter metadata
state. The operation uses frontend authentication and candidate selection only.

`storage_rpc/testdata/peering_abandonment_inspection_rpc_v37_v1.hex` pins the
request and success frames, 267 decoded bytes, aggregate SHA-256
`466086b7ac780817efbc670d9cec5f9e7b402284b8a748958f3da7fd7f6b873d`.
The specimen's source is opaque framing data; the Unix/TLS regression uses an
actual retained finalizer. No predecessor bytes or outer framing changed.

The separate candidate restart observation uses **PBRQ/PBRR V1**. Its
request binds the later route and absolute cutoff to the earlier pending
command's epoch, index, CRC64, and SHA-256. Its response binds the canonical
request with SHA-256 and distinguishes no pending evidence, original source
pending, and an installed, publication-started, or applied successor. A
successor carries its own exact identity and the versioned replica prefix.
These are payloads only: no message kind, frame version, or durable format
has changed, and decoding does not authenticate a speaker or grant authority.

`storage_rpc/testdata/peering_abandonment_restart_payload_v1.hex` pins the
request and all five replies as six standalone payloads, 585 decoded bytes,
aggregate SHA-256
`3e319b839a76d10a23b873dbd9e448c35a61885917e0ba9a143e24a2b91539bd`.
The specimen uses settled-prefix request V1 and metadata proof carriers
log-hash V1 and canonical state digest V10.

The applied observation must be anchored at index one with the hash
derived from the request PG and destination epoch, genesis predecessor,
and successor checksum. The last payload in the original specimen had an
arbitrary hash and remains frozen as rejection evidence. The corrected
`storage_rpc/testdata/peering_abandonment_restart_applied_payload_v1.hex`
appends the valid 129-byte reply, SHA-256
`9319e741ba5458f50e7638ff2610c58ce6ac9be510d1ae2dda48136b5636cb64`.
This tightens validation of the candidate V1 payload without changing the
grammar or any activated transport.

RPC V37 kind **206** (`StagingPeeringAbandonmentRestartInspect`) selects
PBRQ/PBRR V1 for authenticated frontends and the dedicated Peering
receipt reader. Outside the test selector, the storage node must be
provisioned with the receipt-reader credential and have an installed,
process-bound full map matching the reported source and successor cohort.
This read grants no mutation authority. Existing kind 205 remains
unchanged. The independent
`storage_rpc/testdata/peering_abandonment_restart_rpc_v37_v1.hex` fixture
pins one request frame, all five success frames, and a work-budget
exhaustion error frame: 1,035 decoded bytes, aggregate SHA-256
`e5288878125172eb2c8f211788d6bd61ef49a80cf57cc91225194267d007c85c`.
No outer or durable format version changes; disabled nodes return
UnsupportedOperation.

### Candidate Peering successor handoff payloads — 2026-12-08

**PSHQ/PSHR V1** is the standalone payload for handing an already-installed
successor back to the selected storage primary. It binds the exact PBRQ
V1 route and historical source, authority incarnation and Raft term,
target process, ordered cohort digest, successor identity, prefix, phase,
and original absolute cutoff. A confirmation hashes the entire request
and can be encoded only for an exact matching successor report. A hash
match is not authentication and does not admit effects.

`storage_rpc/testdata/peering_successor_handoff_payload_v1.hex` freezes
the request/confirmation pair for each of the three phases (957 decoded
bytes, aggregate SHA-256
`9439e5121be0500607882f56c8c47d16b95f58eecc36020331341917ede6cd54`).
The nested proof uses log-hash V1 and canonical state digest V10. No
outer RPC kind, wire dispatch or durable format was introduced by the
standalone payload slice.

V37 kind **211** (`StagingPeeringSuccessorHandoff`) carries those unchanged
payloads. Only the dedicated Peering authority credential is allowed.
The receiver requires a process-bound full map with the same Raft
read-index term, authority incarnation and ordered cohort, then compares
fresh durable evidence. This is read-only confirmation, not recovery apply.
`storage_rpc/testdata/peering_successor_handoff_rpc_v37_v1.hex` freezes the
six corresponding frames (1,287 decoded bytes, aggregate SHA-256
`49bb0f1539dad37bba68c0ecf17bf5ded8e86f191a3c29b4c6248262eb42c694`).
No prior frame grammar or durable format changed.

### Candidate Peering replica delivery payloads — 2026-12-06

**PDRQ/PDRR V1** separates replica delivery from source preflight and restart
discovery. The request carries the recipient route and signed selection's
portable cutoff, primary, authority incarnation, cohort digest, historical
tip and command identity, and exactly one complete successor (CRC64 and
SHA-256). Its context carries the original finalizer; the request does not
repeat that body. A confirmation carries the SHA-256 of the exact request
and the applied replica prefix at index one, with the expected log hash
derived from the request PG, destination epoch and successor checksum.
These checks bind a reply; they do not authenticate a peer or admit apply.

`storage_rpc/testdata/peering_replica_delivery_payload_v1.hex` freezes the
standalone request and reply (301 decoded bytes, aggregate SHA-256
`ca6de71008919be1a7f94574afe4f3d31cf5f8a467244583caefa3024f091450`).
The framing specimen uses opaque successor bytes, settled-prefix request
V1, and proof carriers log-hash V1 and canonical state digest V10. The
separate owner canary serializes a real source-bearing successor. No
message kind, outer frame, or durable format changed in that slice.

The test-only receiver now assigns V37 kind **207**
(`StagingPeeringReplicaDelivery`) to those payloads. It requires a storage
credential with the selected primary's current process incarnation. The
connection is one-shot; the reply envelope sets reuse to false. The frame
test appends the unchanged frozen payloads to independently pinned request
and reply headers and the literal success envelope. Together those two
frames are 411 decoded bytes, aggregate SHA-256
`25f29009103f2deaa1e02301bc5b6debaaf59f0ecf442591b39a734b498baf2e`.
No previously assigned kind, outer frame version, or durable format changed.

V37 kind **208** (`StagingPeeringReplicaProgress`) uses
**PPRQ/PPRR V1**. It shares the request fields and bounds of delivery,
but separate request and reply magic prevent cross-dispatch. The reply
binds the complete request by SHA-256 and carries either the exact old
prefix or the applied destination prefix. As with kind 207, a one-shot
connection requires the installed primary's current storage credential.
The ordinary receiver requires the installed full-map projection to carry a
Raft ReadIndex term and one read-only PG snapshot; it issues no write
authority. Kind 207 remains test-only. No envelope or payload bytes changed.
`storage_rpc/testdata/peering_replica_progress_payload_v1.hex` freezes one
request and both reply forms (375 decoded bytes, aggregate SHA-256
`613eb78514d2e7d53f885df5e8482f59c17b3cfe040a965687c5d2c9531f0191`).
The frame test also pins all three V37 headers and the two one-shot
success envelopes. Kind 207 and its fixtures are unchanged.

### Test-only applied Peering cohort confirmation

V37 kind **212** (`StagingPeeringAppliedCohort`) reuses the Applied
`PSHQ/PSHR` V1 pair. The authenticated operation distinguishes it from kind
211: a kind 212 response also requires a successful read of every replica
in the ordered cohort. Neither reply is authority to mutate a PG. The
candidate is control-plane-service-only and rejects non-Applied requests.
`storage_rpc/testdata/peering_applied_cohort_rpc_v37_v1.hex` pins the two
outer frames (429 decoded bytes, aggregate SHA-256
`0db4cdd392c8ee82f18e3cfe6959daffd7d8890c750b46fbe8f3a05378c6ad90`).
Kind 211, the payload versions, and the production frame version are unchanged.

### Test-only Peering finalizer preparation

V37 kind **213** (`StagingPeeringFinalizerPrepare`) carries the bounded
`PFRQ/PFRR` V1 pair. It is control-plane-service-only and still requires the
candidate receiver selector. The authenticated kind distinguishes it from
the advisory handoffs at 211 and 212. A successful response follows exact
Applied cohort inspection but authorizes neither release nor retirement.
`storage_rpc/testdata/peering_finalizer_preparation_rpc_v37_v1.hex` pins the
request frame and success response frame (624 decoded bytes, aggregate SHA-256
`097cfc6b6c521de8a61af7917e1a26c56a43905ebe6b6d963b1aef3256696c28`).
The previous payload fixtures and production frame version are unchanged.

### Candidate Peering finalizer release payload

`PFLQ/PFLR` V1 is test-only. The request
wraps the canonical `PFRQ/PFRR` V1 pair, retaining the original term, nonce,
cutoff, and exact proof and bucket identity. The confirmation carries
SHA-256 of the entire release request and has its own magic and version.
It is correlation evidence only: these codecs confer no authentication or
release authority. `storage_rpc/testdata/peering_finalizer_release_v1.hex`
pins both payloads (558 decoded bytes, aggregate SHA-256
`4c0d3d7a41ddc91fc0e95f6be83dec5d2abf8a5f665c4b9d63cd36a78f325485`).

Test-only V37 kind **214** (`StagingPeeringFinalizerRelease`) carries these
payloads under the distinct V1 `PeeringFinalizerRelease` service tag **7**.
The principal bytes are `06 07`; the V1 production catalogue does not contain
this tag. V2 now recognizes the principal without activating the candidate RPC.
The credential cannot prepare or call legacy ProofRelease, and the
advisory authority credential cannot use kind 214.
`storage_rpc/testdata/peering_finalizer_release_rpc_v37_v1.hex` pins both
frames (668 decoded bytes, aggregate SHA-256
`69a53aa621a93f070303989527195a3553483b2961424d9337257ee9e36404c7`).
The candidate carrier did not by itself advance either outer version.

### Authentication-envelope V1 predecessor bytes

`control_plane/testdata/auth_envelope_v1_catalogue.hex` preserves the original
27 signed V1 envelopes, including their authenticators. The 4,093-byte
aggregate retains SHA-256
`d98b0d064e3d8c3544b338ab0dda0c6967b4353d5df9ab6eaefe484001c5c975`.
`control_plane/testdata/runtime_map_status_cp_rpc_v14_v15_v16_v18_v19_auth_v1.hex`
preserves all ten signed request/response frames covered by the existing
composite test (1,860 bytes, SHA-256
`36d5148ebcc270b0e1c145ca0fb162898c9f0eb863c0795696854be4a4c10a5a`).
These files are immutable across the next
authentication version advance, including when an outer RPC version stays
unchanged. Existing V20/V21 Peering composites remain separate exact fixtures.

### Authentication-envelope V2

V2 adds the dedicated Peering finalizer service tag 7 to the production
principal and target grammar. The signed header and authenticator layout are
unchanged. `auth_envelope_v2_catalogue.hex` in `control_plane/testdata/` pins
29 frames (4,382 bytes, SHA-256
`e158e8bb2924f1058f8745f94799f677e15ad319ea2ebbd285b828bf1a5d0015`).
The separate `*_auth_v2*.hex` composites in that directory pin RuntimeMapStatus,
Peering selection, retirement acknowledgement, and both marker lookups.
Their predecessors remain byte-for-byte unchanged.

Control-plane, Raft peer, and storage-node listeners reject correctly signed
V1 frames before dispatch. There is no mixed V1/V2 interoperability or
fallback. The transport and payload versions did not change for this
independently framed envelope advance. The dedicated finalizer's mutation
RPCs and managed credential provisioning are still gated.

### Signed V37 Peering finalizer predecessors

`storage_rpc/testdata/peering_finalizer_rpc_v37_auth_v2_transport_v1.hex`
freezes six complete authenticated records: a request, success response,
and stale-route response for each of kinds 214 and 215. It includes the
V37 inner frame, V2 authentication envelope, transcript binding, and V1
authenticated transport prefix. The aggregate is 2,953 bytes, SHA-256
`9890ef2fadae458295dc85b489b33368d4e3b369cb3b0bc94c9e9db91f053d72`.
This is candidate-only evidence, not production dispatch admission. Keep
these bytes along with the inner frame specimens when the frame version
advances.

### Storage-node RPC frame V38

V38 adds kinds 214 (finalizer release) and 215 (finalizer retirement) to the
production frame reader and gives each its exact candidate request cap.
This is framing only: production authentication admits neither operation,
and the production handler does not dispatch either effect. The candidate
payloads remain V1; the shared authentication envelope remains V2.

The current frame catalogue appends V38 composites alongside the existing
V37 files. The reader rejects the frozen V37 outer-frame corpus and inline
predecessor specimens before interpreting their kinds or payloads. Signed
V37 finalizer composites also remain rejection evidence. The V38 composite
`peering_finalizer_rpc_v38_auth_v2_transport_v1.hex` keeps the existing
authentication and transport grammars (2,953 bytes, SHA-256
`9bec3ae6adf386e70836ac867344873cf4f749cc7a8b48696807700e5f203f49`).
There is no V37 reader or mixed-version mode.

### Candidate Peering finalizer retirement payload

`PFTQ/PFTR` V1 is test-only and has no assigned RPC message kind. The
request carries the original preparation, exact historical bucket target,
and SHA-256 of the confirmed PFLQ—not the proof bytes. A receiver with the
exact durable proof can reconstruct and check that digest. PFTR separately
binds the entire retirement request. The codec itself proves neither
authentication nor retirement. The frozen pair,
`storage_rpc/testdata/peering_finalizer_retirement_v1.hex`, is 395 decoded
bytes, aggregate SHA-256
`f6e6fdf1f55666c8d1949d33494c0f97cfd672201ef2f7c431e1c494f6e385e1`.

Test-only storage RPC V37 kind 215 carries the unchanged PFTQ/PFTR V1 pair.
Only the dedicated Peering finalizer service credential can use it; the
receipt reader and ordinary client roles cannot. Neither the frame grammar
nor the release kind (214) changes. The frozen request and success-response
frames in `storage_rpc/testdata/peering_finalizer_retirement_rpc_v37_v1.hex`
are 505 decoded bytes with SHA-256
`1d57658ea0398e1cfe6eafb7cfe16858dc18af04cc68db544ec820c8661f7869`.

### PG schema V17: request-bound Peering retirement receipt

V17 adds nullable, length-checked `retirement_request_sha256` to the existing
local Peering retirement singleton. NULL identifies a local receipt; a bound
receipt carries the SHA-256 of the complete canonical PFTQ. The candidate
writer inserts the binding in the slot-deletion transaction; exact retries
must match the binding as well as the complete command and applied prefix.
This table remains outside canonical state and checkpoint transfer. No extra
durability commit, command or wire format is added; remote dispatch is gated.

`pg_store/schema_manifests/pg_schema_v17.catalogue` freezes all 107 objects
(62,374 bytes, SHA-256
`12e1ea8b67458c9163ade95b935414fc861ab0b7389208f24f6a26865490efdf`).
V16 remains immutable predecessor rejection evidence.

### PG schema V16: exact Peering marker deletion receipt

V16 adds one nullable, length-checked `prune_command_sha256` column to
the existing local removal singleton. NULL denotes an active removal
marker; completing its deletion replaces that phase with the exact
prune digest in the same row and transaction. Old marker readers and
receipt-removal retries do not accept the completed phase. The
completion receipt authorizes exact local retry, not deletion based on
absence, and still occupies the singleton until final retirement. No
new file, table, command, checkpoint, transfer, or RPC grammar is added.
The mutation is test-gated.

`pg_store/schema_manifests/pg_schema_v16.catalogue` freezes all 107
objects (62,254 bytes, SHA-256
`941fdef6df0dec4d980b5130c5c088090dc0df4d6ce90dc6477323b547544b40`).
The V15 catalogue remains immutable predecessor evidence.

### PG schema V15: durable Peering receipt removal

V15 adds the STRICT, singleton `metadata_command_peering_retirement_removals`
table. A local receipt carries the maintenance pin until the same SQLite
transaction copies its exact identity into the removal table and deletes the
receipt. The removal record contains the same source and successor command
identities and the unchanged versioned applied-prefix bytes. An exact retry
checks all fields and requires no coexisting live receipt; absence, a crossed
record, or a recreated receipt is not success. The record does not pin local
history and is not included in canonical state or checkpoint transfer.

`pg_store/schema_manifests/pg_schema_v15.catalogue` freezes all 107 objects
(62,149 bytes, SHA-256
`6f2daa344dbf4d95b0ef43ea65f50a761b46e0cc22c19c8de1cd9f557dd66fa9`).
V14 remains immutable rejection evidence. No command, checkpoint, RPC, or
canonical digest format advances.

The V37 inspection kind **210** reads only the durable
removal marker. `PRMQ` V1 (234 bytes) carries the reporter/PG/topology and
absolute cutoff, exact source identity, reporting process incarnation, fresh
16-byte attempt ID, exact successor and versioned prefix. Positive-only
`PRMR` V1 (38 bytes) binds the full request by SHA-256. The authenticated
storage transport covers the exchange; decoding alone is not evidence.
The operation permits only a separately provisioned control-plane
service principal. Its reader has no other storage-RPC permissions; the
existing authentication envelope and operation binding are unchanged.
`peering_receipt_removal_rpc_v37_v1.hex` freezes both frames (382 bytes,
SHA-256 `8665548848c0cf2feaa7cd0ee0803731e47b7c608696fc397e14a38db29176df`).
V2 uses the same widths with a strictly later access epoch in the route
header; the successor and its proof retain the original epoch. Replies
carry the request version and hash the complete request, including both
epochs. `peering_receipt_removal_rpc_v37_v2.hex` freezes both frames (382 bytes,
SHA-256 `05ba45c172364ce13b149db90e426d21e4793d8f0af6b2f27d3a11f7e67309f8`).
V3 asks for the completed deletion receipt, not the active marker. The
access epoch may equal or exceed the successor epoch; the 266-byte request
appends the exact committed prune-command SHA-256. The 38-byte reply binds
that digest and the rest of the request by SHA-256. V1/V2 still reject
completed receipts and V3 rejects an active marker or an absent receipt.
`peering_receipt_removal_rpc_v37_v3.hex` freezes both frames (414 bytes,
SHA-256 `324cb7d583ee21d9b605b6fb84c2cad8f651a65368923afb5e1c53cfc4357893`).
The existing kind 209 and its exact fixtures are unchanged.

The receiver now serves the already reserved kind 210 in ordinary dispatch
when the receipt-reader credential is provisioned. It does not require the
candidate write selector. There is no change to the pinned V37 frame, the
V1–V3 request/reply bytes, or the authentication envelope. The authority
can qualify individual read-only observations and consume each exact
observation once for prune or completion. Provisioned managed storage nodes
resume local receipt work periodically; provisioned Raft authorities
periodically select the corresponding ledger transitions.

The test-gated authority retirement trial has an inner `CPTC` V1
completion input (256 bytes). It binds the exact receipt and prune
digest plus the authority, access epoch, reporter process and endpoint,
acceptance time and cutoff. Its magic is distinct from `CPTP` V1 so
completion cannot decode as prune authorization.
`peering_retirement_completion_input_v1.hex` freezes the inner input
(SHA-256 `df7fb0ef662417994da44a049510b967229716f6399dd383b34eb54967828d9f`).
The trial input is retained unchanged inside the V24 Raft command.

The separately gated `CPTX` V1 candidate snapshot pairs the complete
framed V35 snapshot (snapshot V1) with a `CPTL` V1 terminal ledger.
Two big-endian u32 lengths delimit the nested carriers; a SHA-256 digest
covers all preceding bytes. `CPTL` contains independent, sorted floor
and receipt tables. A 12-byte PG floor binds a PG and inclusive retired
source epoch. A 210-byte receipt binds the receipt subject, exact prune
digest, and exact completion input digest. The restore path checks the
count, topology and epoch bounds, retained reports and live authority.
The ordinary Raft snapshot decoder still rejects `CPTX`.
`peering_terminal_cptx_v1_state_v35_cptl_v1.hex` freezes one exact
nonempty composite (739 bytes; SHA-256
`21bc821742613588308010536842c092c32e58494a92e9d23d2fd2eb4c424331`).

The V36 snapshot instead embeds that same `CPTL` V1 ledger
in the canonical `peering_terminal_retirements` field. Empty ledgers
omit the field. The ordinary snapshot envelope remains V1. The
reader uses the ordinary canonical parser and validates the terminal
fence before pruning route history. Current readers reject V35; only
the historical CPTX fixture parser still checks the nested V35 grammar.
`state_v36_cptl_v1_snapshot_v1_terminal_candidate.hex` freezes the
nonempty candidate (959 bytes; SHA-256
`d483e9de13a2d1cf04b5e90d101127977a5aa687762e47ee91b41aac8ce004e9`).

### PG schema V14: local Peering retirement evidence

V14 adds one STRICT, singleton `metadata_command_peering_retirements`
table per PG. The test-gated writer inserts the exact reporting node,
historical source identity, index-one destination successor identity
(including both SHA-256 digests), and the 34-byte versioned applied
prefix in the same transaction as deleting the marked slot. The receipt
is local coordination state, not a canonical metadata row or a
checkpoint-transfer payload. No additional durability commit, command,
or RPC is introduced. While the receipt exists, its PG's checkpoint
recording and pruning, log compaction, and transfer initialization,
replacement or adoption are blocked in their existing transactions.
The pin also prevents new command admission or prefix advancement;
an exact read-only contextual replay remains valid.
Authority history retention now uses the historical pending report before
acknowledgement and the acknowledgement ledger afterward. The ledger pins
the exact source and successor PG routes; loading a snapshot restores
those roots before pruning. This does not change the carrier layout.
An acknowledged successor's epoch exit records its ordered PG route
even if the route is unchanged. Restore requires that explicit entry
for a historical successor; a newer route with the same member set
and primary cannot stand in for it.
Production reporting and acknowledgement-driven receipt removal remain gated.

`pg_store/schema_manifests/pg_schema_v14.catalogue` freezes all 106
catalogue objects (61,273 bytes, SHA-256
`c4df419259995154694838060680b89973f63050efcce2b3da5a6e1f01bda36f`).
V13 remains frozen and is rejected as a predecessor; no implicit
migration is supplied.

The test-only V37 retirement inspection uses kind **209** and
`PTRQ/PTRR` V1. The 120-byte query binds the destination route and
historical source. The 128-byte positive reply binds that exact query
by SHA-256 and carries the exact destination successor and applied
prefix. Missing or conflicting evidence yields an error, never a
success variant. `storage_rpc/testdata/peering_retirement_payload_v1.hex`
freezes both payloads (248 decoded bytes, aggregate SHA-256
`def8dc16b40aaa035bd1c9ef6fda48894585cc62a1d4a3bb719c2a0cdd417636`);
the frame test independently pins the two V37 headers. Kind 206
restart discovery and its earlier absence/rejection evidence are unchanged.

### Peering acknowledgement carriers and state V34

The test-only CPTS V3 retirement-phase candidate keeps the V2 header
and row identity, changes the inner version, and appends one phase byte
per row: 1 for an acknowledgement; 2 for exact marker-deletion authority.
The same one-row-per-PG bound applies across both phases. The V34
snapshot path does not write or accept CPTS V3. The independent
`peering_retirement_phased_ledgers_v3.hex` corpus freezes the empty,
acknowledged, deletion-authorized, and mixed ledgers (916 binary bytes,
SHA-256 `798427e47e7689c20ad06940faa9fc0f6c24d1a97f4ba9e3ffae4fd0d09e838d`).
CPTS V4 appends a 32-byte slot to each V3 row. An acknowledged row must
leave it zero, and a deletion-authorized row carries SHA-256 of the
entire canonical CPTP command that changed its phase. The V4 candidate
reader rejects V3, which cannot establish exact replay identity. The
append-only `peering_retirement_phased_ledgers_v4.hex` corpus freezes the
same four shapes (1,044 binary bytes, SHA-256
`49c87c1e45b3f2198ab4bef694b37ec29d0c9bb23680fb454d029ca5959beca4`).
State V34 keeps CPTS V2; state V35 selects CPTS V4.

The test-only CPTP V1 prune replay input binds the complete receipt, a
domain-separated SHA-256 of the V2 acknowledgement row (including its
ordered-cohort digest), current access epoch and authority, reporter
incarnation and endpoint digest, and the accepted time and immutable
cutoff. `peering_retirement_prune_input_v1.hex` freezes all 256 bytes
(SHA-256 `27fe50ec0215d4e079e91f4b7d154e500d58bfe400afdaf957db2cf3aeb054d9`).
CPTP V1 is carried by V23 command tag 19; bare CPTP bytes are not a
framed command and decoded log data is not proposal authority.

`CPTA` V1 is a fixed 216-byte command payload carrying the retirement
identity and the authority observation, acceptance and upper cutoff times.
`CPTS` V2 is the state V34 snapshot ledger: a fixed header and one
218-byte row per acknowledged PG in ascending PG order. Each 186-byte
identity binds the reporter, exact source and successor, versioned
applied prefix, authority incarnation and ordered process-cohort digest.
V2 appends a 32-byte SHA-256 of the domain
`argmin-peering-retirement-successor-order-v1\0` followed by the
big-endian u32 node IDs in acknowledged order. Apply derives it after
validating the command's process-cohort digest. Restore compares it
with the retained successor route, without needing historical process
incarnations, endpoints, or primary-selection leases. It requires the
reporter to belong to the retained cohort, not to be first in its order;
replicated apply checks the actual primary selection. V1 lacks the order
proof and is rejected. The ledger reader requires a known PG and reporter,
consistent epoch and incarnation, and rejects coexistence with the exact
acknowledged anchor.
State V34 writes a nonempty ledger as one lowercase-hex field after the
PG records. An empty ledger is represented only by field absence. The
reader caps the field at one row per configured PG before hex decoding.
The candidate acknowledgement read uses `PTCQ` V1 (184 bytes) and `PTCR`
V1 (38 bytes). Both use a four-byte marker and big-endian u16 version.
The query carries a 16-byte attempt ID, u64 process incarnation, u64 absolute
cutoff, and the 146-byte receipt subject (PG, reporter, source, successor and
prefix). A positive confirmation carries SHA-256 of the complete query. The
inner fixtures pin both byte sequences. Control-plane RPC V21 carries this
exchange under kind 21 (diagnostics metric tag 19), with a 4 KiB envelope cap
before allocation. The existing authentication envelope binds the outer
kind, cluster and storage reporter. The linearized read requires the
reporter's current process incarnation. No storage mutation is authorized.

`rpc_v21_canonical_v10_aggregate.hex` is 15,635 bytes, SHA-256
`4b156e77c8e9888fbd5a0797595b8fcf20391b926a3a42a427049780c5adc205`.
`peering_retirement_ack_cp_rpc_v21_auth_v1_payload_v1_state_v10.hex`
pins the signed request, positive reply and rejection in 830 bytes, SHA-256
`7d9f46f776eebd13c42e1f9bf33b3823543b06050b92ffcce8ec83faf001fc12`.
The V20 catalogue and signed selection composite remain immutable, and
the V21 reader rejects V20 frames before payload reservation.

`ARGCPCMD` V22 selects `CPTA` V1 as fixed-width tag 18. Replicated
apply validates the current anchor, prefix, cohort and captured time before
recording an acknowledgement. Wire decoding is not live proposal
authorization. Live submission and receipt pruning are not enabled.

`control_plane/testdata/peering_retirement_acknowledgement_carriers_v1.hex`
freezes the current command and the predecessor empty, single-row and
two-row V1 ledgers (804 decoded
bytes, aggregate SHA-256
`bb75f19e20db2347c33356f240a57b9af240fc4d75d6774b5e18a662bbbacf57`).
`control_plane/testdata/peering_retirement_acknowledgement_ledgers_v2.hex`
freezes the current three ledger forms (684 decoded bytes, SHA-256
`5557e05b9dd4c142fe60604d74ae6b78c5da317262ea190cb081999573465dd0`).
Snapshot envelope V1, journal record/file V2, peer V4, restart artifact V6,
and WAL framing remain unchanged. The V34 logical-state corpus and the
affected snapshot, journal-chain, restart, peer, and compaction composites
are appended alongside their V33 predecessors:

- `state_v34_canonical_v10_aggregate.hex`: 11,221 bytes, SHA-256
  `8bfcbe31c5abee45304ef4bd87e6b89eabbf8470d81cd9b2d5bb1c699e3005ea`.
- `state_v34_cpts_v2_snapshot_v1_with_routes.hex`: 950 bytes, SHA-256
  `ec396519c8465fa627996f8efe2c495807e8285155e1613de8f1bfc486f9cd3d`.
- `state_v34_cpts_v2_snapshot_v1_no_source.hex`: 854-byte missing-source
  rejection specimen, SHA-256
  `c2e8bf6e4d1f5654e59d4951bc170a94fc53b00d0e2e5fececa71919b8f1758a`.
- `state_v34_cpts_v1_snapshot_v1_with_routes.hex`: 886-byte predecessor
  rejected at the inner ledger version, SHA-256
  `231fe897892f2f62d37b0a76c025a6774efb28528c5e593e4895d8ea8b8dd6eb`.
- `state_v34_cpts_v1_snapshot_v1.hex`: 790-byte rejection specimen with a
  nonempty ledger but no source route, SHA-256
  `51024a3848ab89f1a379d9a6b8ae591df507c48f67c10e7f5ef1488b2e3e1747`.
- `restart_v6_command_v21_state_v34.hex`: 2,200 bytes, SHA-256
  `252e8f8f449429eb6eaaffdce4589e9d7d78ffadd8dee7eb1a833a7141dbdb4b`.
- `peer_v4_command_v21_state_v34.hex`: 2,402 bytes, SHA-256
  `fd31b444b04da74087a6761f10348e12d2955891fdc36b6e35467a270f0efbb6`.
- `compaction_v6_state_v34.hex`: 236 bytes, SHA-256
  `611688fcd310c447b13f4314fb3b979ff34711fb3edac12d83fb5808ac0c45ce`.

The journal state seed and two successive command-chain digests are
`2b114e897823d267`, `86b81be5a0a71676`, and `6dfde51f55d3c11e` at V34,
following V33's `712810a129ee6062`, `1276146504238987`, and
`5f3dc2398b95617b`.

The V22 command bump leaves state V34 and the nested CPTA V1 grammar
unchanged. CPTS V2 advances independently. The V21 command catalogue and composites remain
immutable; current readers reject V21 at the inner command marker.
The new command catalogue and enclosing composites are:

- `command_v22_canonical_v10_aggregate.hex`: 3,071 bytes, SHA-256
  `d94635c510df3e70e311410dd172bfd19f7b7cce9d0344c951ec189f1033fefa`.
- `restart_v6_command_v22_state_v34.hex`: 2,200 bytes, SHA-256
  `64d84adebd941d79fd4053de85670bfbfc06de619ad775b9e527f381b84a67ac`.
- `peer_v4_command_v22_state_v34.hex`: 2,402 bytes, SHA-256
  `30d28365979f026a8fd578b1af3a6f0d5bda593606e657d7c18e0f0a3f087de5`.
- `wal_v2_command_v22.hex`: 714 bytes, SHA-256
  `316dac2f940903908022538724515d0a36aa66db3ae6e78779620b825ab62e11`.

Journal V2 keeps the V34 state seed `2b114e897823d267`; the two
successive V22 command-chain digests are `30ace8bc9690feaf` and
`801c866449cb82af`. The state-only compaction fixture is unchanged.

### Control-plane state V35: exact Peering prune identity in snapshots

State V35 writes the CPTS V4 ledger in the existing canonical field and
omits an empty ledger. Both phases retain the source and ordered
successor routes. A deletion-authorized row survives snapshot restore
with the digest needed for exact replay, but does not count as a live
acknowledgement. The snapshot envelope stays V1. V35 rejects V2 and V3
ledger bytes; the current reader also rejects V34 logical state before
installation. V22 commands did not produce the deletion-authorized phase.

V35 appends these exact composites without replacing predecessor bytes:

- `state_v35_canonical_v10_aggregate.hex`: 11,221 bytes,
  SHA-256 `f9d1e99b06fc8a2f7fe276b7547d6d8eb08fd6ad46bc0608ce01c2f314ad92ba`.
- `state_v35_snapshot_v1_empty.hex`: 143 bytes,
  SHA-256 `851a4562783dd4c965eb34aa71878ad9fe3016e6d692489f59d807ae53ee0990`.
- `state_v35_cpts_v4_snapshot_v1_acknowledged.hex`: 1,016 bytes,
  SHA-256 `e4670c66af8a94e9d666b6e1680ae3a5cf5b704f09493cec9879795a88449b1a`.
- `state_v35_cpts_v4_snapshot_v1_deletion_authorized.hex`: 1,016 bytes,
  SHA-256 `47f32406b56236fcf0ea5f130f99c1a609ac533ff4052a3b608bef2cdab80a3b`.
- `state_v35_cpts_v4_snapshot_v1_no_source.hex`: 920-byte missing-source
  rejection, SHA-256 `65f19fc6eedbc8fddf584e81773c137244598e9f04262ed451b1a5d9f4373141`.
- `restart_v6_command_v22_state_v35.hex`: 2,200 bytes,
  SHA-256 `2ac308657ed41831d35ad7a9f6d8c8d1ea45e84580201d692bc7d2f607b67386`.
- `peer_v4_command_v22_state_v35.hex`: 2,402 bytes,
  SHA-256 `880c1e9b5595f381ac01528abdecfe6b17fa0860ccd93b65e5fd470af8571aa3`.
- `compaction_v6_state_v35.hex`: 236 bytes,
  SHA-256 `f6e027b2675c86fc2863501078adec7807b3483c9c341fd904936cda2483b379`.
- `journal_record_v2_state_v35_command_v22.hex` and
  `journal_file_v2_state_v35_command_v22.hex`: 96 and 209 bytes,
  SHA-256 `757d7567f2bf28b730673c57d291ec37867a4340df5f8ba4dd93f6af32f195a0`
  and `bcbfaa2e950198fc58535de6a7b22a580487a26c1a949c827357dab4b486cdae`.
  The V35 empty-state seed and two successive V22 chain digests are
  `fb9293d035b5e3fa`, `e8a8a40d0f7e4d9d`, and `7b08e3626788ea74`.

### Control-plane command V23: authorize exact Peering marker deletion

V23 adds tag 19, with the fixed CPTP V1 replay payload. State stays V35,
and the snapshot V1, restart V6, peer V4, WAL V2, and journal V2 outer
grammars are unchanged. The generic Raft command sink rejects decoded
prune commands as proposals. The one-shot authenticated owner alone
submits them after exact preflight, while committed Raft replay can
apply the transition and restore its digest. The worker remains disabled;
local marker deletion requires a separate signed V2 lookup.

The V22 command catalogue and composites remain immutable predecessor
evidence. V23 appends:

- `command_v23_canonical_v10_aggregate.hex`: 3,351 bytes, SHA-256
  `1f37109c84b1fe34602f8dddef56afbf6457414f159c40c062d6fd3eba26b08e`.
- `restart_v6_command_v23_state_v35.hex`: 2,200 bytes, SHA-256
  `1e46ccfb3f4b4bcca286d9e431f804da35b180f75e1ee88831dbb8d712c93b1f`.
- `peer_v4_command_v23_state_v35.hex`: 2,402 bytes, SHA-256
  `a55ac9f4b49768234c78e537c2aa1666bdab006f487f48138c6fcf0366075413`.
- `wal_v2_command_v23.hex`: 714 bytes, SHA-256
  `ec481b1d8e35bf217772ec07c33337812939f421b5946838529cee26864a919f`.
- `journal_record_v2_state_v35_command_v23.hex` and
  `journal_file_v2_state_v35_command_v23.hex`: 96 and 209 bytes,
  SHA-256 `34730cb295a7c16f8ce111b160dca3253586f6d792ef931659d9c68f9443dfc2`
  and `ad1a0eaf913642a96356882fd2a6dd322f388da03717ba85f0bf6b5ecfb99e3f`.
  The V35 seed remains `fb9293d035b5e3fa`; the two V23 chain digests are
  `bffda6338a19dcda` and `30d6642f946ad442`.

### Control-plane state V36 and command V24: retire marker authorization

V24 adds tag 20 with the exact `CPTC` V1 payload. Committed replay
atomically removes the live marker-deletion authorization and records
the reporter receipt and PG floor in V36. Generic Raft submission and
the single-authority command sink reject this command. The Raft host
can submit it once from an authenticated completion holder; no production
worker submits it yet. The snapshot V1, restart V6, peer V4, WAL V2 and journal V2
grammars are unchanged. Exact V35/V23 predecessor bytes are retained.

- `state_v36_canonical_v10_aggregate.hex`: 11,221 bytes, SHA-256
  `dd5cf94d329d06909b36732097f16ca6849f6c36981c2c9b8bf7b4b04471cb0f`.
- `command_v24_canonical_v10_aggregate.hex`: 3,631 bytes, SHA-256
  `0a73abe1b1a294e5f8ff819107b422fff3da62b9ee2736f8a2125dcb1c970d5b`.
- `restart_v6_command_v24_state_v36.hex`: 2,200 bytes, SHA-256
  `d69e27f2d523b117f415b089be64950f8a97a6fd115fe4ba84cdb0dd54403f5b`.
- `peer_v4_command_v24_state_v36.hex`: 2,402 bytes, SHA-256
  `f932bd9e01fcb216a6e3a19b188cf2cdfdaf17a7b612441f44a25a9e73e8183c`.
- `compaction_v6_state_v36.hex`: 236 bytes, SHA-256
  `2e8a314a43b6490d01522b8216fc25f1ba055f56cfc19fbfa2b2032be8a765a0`.
- `wal_v2_command_v24.hex`: 714 bytes, SHA-256
  `6723dfae354627e7f329acb8936673e5e205002ee20135b82584cd4c51e42592`.
- `journal_record_v2_state_v36_command_v24.hex` and
  `journal_file_v2_state_v36_command_v24.hex`: 96 and 209 bytes, SHA-256
  `c422d34651a05a23cedb470e4cee540ecfe27950a4164095a772ff5bcea7de70`
  and `545afdca86e2ee56fe457b494a7c17ba6b3474d249c660550ef72828ff3efa19`.
  The seed is `becfd268bb982236`; the two V24 chain digests are
  `30fc84080feee32b` and `ccd6ad3b607c24bd`.

### Authenticated Peering marker-completion lookup

PTCQ/PTCR V3 shares the control-plane RPC V21/auth V1 retirement lookup
operation. Its 216-byte request appends the exact prune SHA-256, and the
38-byte positive reply hashes the complete request, including the
attempt and reporter process. The V1 acknowledgement and V2 deletion
authorization grammars and fixtures are unchanged. Positive lookup
requires the exact durably covered V36 completion receipt and a
current leased reporter. The reply alone authorizes no local mutation;
storage must reacquire current admission and match the exact local receipt
before clearing it.

- `peering_marker_completion_lookup_payload_v3.hex`: 254 bytes,
  SHA-256 `353a0ee65aa77bdd1e3c0d8804cf2a3ad82acb096345d83d9a2aa26195bf2e6f`.
- `peering_marker_completion_cp_rpc_v21_auth_v1_payload_v3_state_v10.hex`:
  851 bytes (signed request, positive, and negative replies), SHA-256
  `052124be54b7a4147b0cdedb05fb9043f64cb4c6436ef5381c57b23e9fa52cae`.

### Authenticated Peering marker-deletion query

The V2 query shares the existing authenticated retirement read
operation (control-plane RPC V21, auth V1 and signed payload binding).
The inner PTCQ/PTCR V2 grammar distinguishes marker-deletion authority
from the V1 acknowledgement. Both queries encode the same fixed
184-byte subject/attempt/process/cutoff layout. A positive V2 reply
contains its V2 header, SHA-256 of the exact query, and the committed
prune-command SHA-256. Its 70-byte reply cannot be used as a V1
acknowledgement. Missing, crossed, unsigned, and expired observations
do not grant authority.

- `peering_marker_deletion_lookup_payload_v2.hex`: 254 bytes,
  SHA-256 `23e31cd42b8134b02ee35592e4a51c84530467f5a9f379c015d579f97c1f638b`.
- `peering_marker_deletion_cp_rpc_v21_auth_v1_payload_v2_state_v10.hex`:
  signed request, positive reply, and rejection frames, 865 bytes,
  SHA-256 `5b051005c215a6cd34b1f0f902b3235eee0ec4ea07ad7a6c34391066ed87b425`.

The V1 payload and envelope specimens remain unchanged. V2 dispatch
remains test-gated; no live format or mutation path changes.

### Candidate control-plane Peering primary selection payloads — 2026-12-06

The **PSLQ/PSLR V1** payloads were frozen independently of the outer RPC.
The fixed 105-byte query carries a per-dispatch 128-bit
attempt ID, PG/destination epoch, requesting process incarnation, exact
historical command identity (epoch, index, CRC64, SHA-256), and absolute
cutoff. It carries no caller-selected node ID; future transport admission
must supply the authenticated storage-node principal. The fixed 123-byte
reply binds the full query by SHA-256 and carries the selected primary,
authority incarnation, historical tip, ordered cohort SHA-256, and issue
and expiry times. Scalars are big-endian. A reply contains no remaining
duration, route permit, or mutation authority.

Independent exact specimens in `control_plane/testdata/`:

- `peering_primary_selection_request_v1.hex`: 105 bytes, SHA-256
  `6db374fc84bb5baa7eef1dc4874a7ac455d22dfdc095281def79cf7e14209ff2`.
- `peering_primary_selection_reply_v1_log_v1_state_v10.hex`: 123 bytes,
  SHA-256 `9f91a7842e463176ecfc1da9b15d04a6b88e93091e69b96b1c5ad4452084cb4d`.

The reply pins the independent V1 log hash and V10 canonical state digest
carriers; a nested version advance needs a new composite, not replacement
of this specimen. Decoding verifies correspondence, not authentication.

Control-plane RPC **V20** now registers kind **20** for this operation,
with a 4 KiB envelope cap applied before buffer reservation or allocation.
It uses the existing storage-runtime-map request and runtime-map response
authentication roles; the signed inner kind distinguishes the read from a
heartbeat. The diagnostic metric catalogue appends tag **18**. Runtime-map,
heartbeat, and authentication envelopes retain their prior inner grammars.
The V19 aggregate remains immutable and is rejected by the outer reader.

- `rpc_v20_canonical_v10_aggregate.hex`: all current operation families
  and response statuses, 14,997 bytes, SHA-256
  `2ce984acfccff96618470fbc128a9f7fae04aa244c0125d12362e7efa0dee1f5`.
- `peering_primary_selection_cp_rpc_v20_auth_v1_payload_v1_state_v10.hex`:
  independently encoded signed request, success and rejection frames,
  840 bytes, SHA-256
  `d3d5c09ff9eacea9b2f72238eab8ddc04d75830096c284c25f7f186de58ba818`.

### Candidate stream introduction request-decision carrier — 2026-11-27

`storage_rpc/complete_stream_introduction_decision.rs` adds an independently
versioned **SICQ/SICR V1** candidate grammar. Kind **199**
(`StagingStreamIntroductionDecision`) now selects it through the test-gated
admitted receiver; production returns UnsupportedOperation. RPC **37**, existing
SINQ/SINR V1 bytes, and all durable formats are unchanged. Deserialization is
framing evidence, not installation authority or live frontend integration.

The request carries the original route/cutoff, logical creation inputs, optional
cleanup deadline and creation reservation proof, without a caller-selected
current-object/upload precondition. The combined response carries the exact
logical snapshot and the existing SINR preparation response. Its SHA-256 binds
the SICQ request; the inner response binds the reconstructed SINQ including that
snapshot. The snapshot admits absent/live/delete-marker PUT or an exact
in-progress UploadPart record, never an unchecked-current-object variant.
Logical inputs and snapshot each have a 2 MiB cap; aggregate limits additionally
account for framing, proof and the existing bounded preparation response. The
response borrows command bytes rather than decoding installation authority.

The append-only composite
`storage_rpc/testdata/stream_introduction_decision_v1_preparation_v1_state_v10_sse_s3_v5_sse_c_v7.hex`
contains sixteen length-prefixed request/response pairs: four snapshot cases,
both SSE modes and both cleanup-deadline presence branches. It pins SICQ/SICR V1,
nested preparation V1, canonical-state V10 record layouts and SSE-S3 V5/SSE-C V7.
Opaque command bodies are format-only specimens. The decoded corpus is **13,664**
bytes, SHA-256
`a2872efcd22fee35357d0961a7b13f79a31b9e28df1e0399a80b2521fda7320b`.
Tests independently decode the literal corpus and compare current encoding;
all earlier introduction/frame fixtures remain untouched. The receiver now parks
the exact underlying SINQ/SINR preparation, and the owning sender retains its
original session through logical validation and handoff to existing installation.
Frontend-only authorization, same-session progress admission and exact-cap framing
tests include kind 199. Its separate complete-command outer-frame corpus is
recorded below; the original sixteen-pair payload corpus is unchanged.

`storage_rpc/testdata/stream_introduction_decision_rpc_v37_payload_v1_command_v14_context_v1.hex`
appends four exact RPC V37/kind-199 frames: PUT/UploadPart requests and successful
combined replies with complete applied-command V14/context V1 bodies. The test
first validates the preserved command specimens against their logical preparation
inputs, then independently compares the entire outer frames. Concatenated decoded
frame size is **4,047** bytes, SHA-256
`2c533ec364a01b237c252dad6315f716461b9b3a883e55601fe30385506c1533`.
These are metadata-only specimens, separate from the authenticated Unix/TLS
installation and finish-path regressions.

### Cryptographically bound recovery observations — 2026-11-10

Recovery authorization now carries mandatory SHA-256 of the complete encoded
pending command, alongside its epoch, index and CRC64. CRC64 alone is never an
exact-command authorization. The live V13 and candidate complete V14 encodings
are hashed as stored, including V14's required context. The historical primary's
reported digest must match, independently of a replica's own exact pending slot.

Coordinated versions for that advance: PG schema **13**, control-plane command **21**,
logical state **33**, control-plane RPC **19**, persisted storage-node runtime
configuration **6**, runtime-map content/current-state digest domains **V4**.
The pending route-dependency table adds a mandatory 32-byte `command_sha256`;
its checksum domain advances to `argmin.metadata.pending-route-dependencies.v3`
and hashes those bytes immediately after the command CRC64 and before the
dependency count. Slot insertion/replacement derives both digest and sidecar in
the existing transaction. Heartbeat remains a bounded read; no fsync is added.
The V3 zero/one/two/five-dependency CRCs are `7f2b0471b4c25795`,
`9f4bc7119be6ed24`, `144ee564efb848b2`, and `5c360089831d90da`;
the preceding V2 inputs and CRCs remain independently checked. The schema-13
catalogue SHA-256 is
`31b89e71da5a40c4ce24e990d7b35940181010459dbc276845847a27f784c5a5`.

The sidecar is not materialized checkpoint state: canonical state **10** and
checkpoint **8** are unchanged. Storage RPC **37**, snapshot envelope **1**,
journal record/file **2**, Raft peer **4**, restart artifact **6**, and WAL
grammars likewise remain unchanged; their independently versioned nested
command/state composites are appended, not substituted. There is no old-format
fallback. Schema catalogues 1–12 and all prior frozen bytes/hashes remain evidence.

Exact control-plane corpora for that slice (decoded bytes / SHA-256):

- State-v33/canonical-v10: 11,221 /
  `d3e01d164175b375ee8b78ee6caec2dc495c89bba8d1e0edacfaad85bc8e66b7`.
- Command-v21/canonical-v10: 2,831 /
  `753e001cfeadaa7a2efb486530dd0077ca616097ea8355d6990fdf4f10834492`.
- RPC-v19/canonical-v10: 14,349 /
  `852baf2de5494ed8e5f3ace2b91113c7fe6452e4fd3c60f5a445486c18c9ebaf`.

The immediately preceding state-v32, command-v20 and RPC-v18 canonical-v10
aggregates are independently frozen under `control_plane/testdata/` and rejected
at their outer versions. Current and predecessor Raft composites are under
`control_plane_raft/tests/`; schema 13 has its own immutable catalogue. Nested
version advances do not rewrite enclosing-format evidence.

Runtime configuration V5's affected present-recovery branch is independently
frozen in `storage_node_server/testdata/runtime_config_v5_pending_recovery.txt`:
326 bytes, SHA-256
`b746fed324d1fa3790a558cad48ac77cffc4b13ac1a67044b1e800fd24dbf66d`.
Its old five-field row is rejected specifically as unsupported version 5 by both
the decoder and durable loader. Relabeling it as V6 still fails for the missing
digest; supplying that new field is the positive decoding control. The earlier
zero-recovery V5 specimens remain unchanged.

### Retained-log validation-budget error — RPC v37, 2026-11-08

Storage RPC advances **36 → 37**. Error code **28** is now
`RetainedLogValidationBudgetExceeded`: the requested retained-log interval
exceeds the server's cumulative validation-byte budget. This is distinct from
generic `ResourceExhausted` (**11**), which never authorizes range-reduction
retries. The error enum has no independent version, so its containing frame
version advances; authentication, metadata-command, checkpoint and schema
versions do not change. No transaction or fsync is added.

Both error codes have independent literal payload and complete-frame specimens.
All v36 frames, authentication bindings and 13 on-disk composite corpora remain
unchanged as rejection evidence. Corresponding v37 composites are appended,
including checkpoint-v7 nested-version rejection, checkpoint-v8 current reads,
and the candidate command-v14/context-v1 retained-log response. The four original
v36 checkpoint-composite SHA-256 fingerprints remain asserted independently.
The candidate v37 complete-log fixture's file SHA-256 is
`164712355d5d15cf48c20fbdeb58c4412743561b3c12441f8b8d1ec7c9d72fcb`.
Installed authenticated tests reject unstructured errors immediately, including
code 28: only the structured request-bound hint below permits a retry. Generic
capacity failures stop immediately, including after that retry. The original
immutable deadline and exact start index cover both attempts. Complete-command
live dispatch is not activated.

### Candidate complete-command carrier integration — 2026-11-08

The private coordinated-integration codec proposes applied command **v14**:
the existing command marker, ID and payload grammar followed by one mandatory
context-V1 field. CRC64 and SHA-256 identify the complete bytes. Missing context,
wrong kind/subject/topology, malformed/trailing data and unsupported versions fail
closed. The unchanged live v13 reader rejects this candidate, and the candidate
reader rejects v13; there is no production dual-version dispatch.

`pg_store/testdata/staging_context_carrier_v14_context_v1.hex` appends seven exact
metadata-only specimens, with literal CRC64 and SHA-256 values: ordinary,
Direct PUT/stream PUT/UploadPart introduction, PUT/part append and source-bearing
part abandonment. File SHA-256 is
`67bfb147ef0a173c7b91c416d049b675ac4e4958096a2cb98feef814b8afde86`.
These freeze the **candidate** composition, not a live-format advance or an
installed RPC/log specimen. All predecessor command/context/source evidence is
unchanged.

The initial abandonment specimen contains source V1 with a v13 finalizer; that
specific composite is now rejection evidence, with source V2 appended below.
The other six compositions remain current candidate evidence unchanged. Pending
installation/replacement, applied-command decoding, recovery dispatch, live
builders, owning submission/custody and affected RPC admission still require
coordinated integration. The original candidate bound (4 MiB + 29) grows to
4 MiB + 32 for source V2's complete ordinary finalizer; production limits do not
change here. This does not close the separate checkpoint-transfer workstream.

### Candidate complete-command abandonment identity — 2026-11-08

`pg_store/testdata/staging_terminal_tombstone_v2_command_v14_context_v1.hex`
appends a 99-byte abandoned-record-V2 specimen whose original-command CRC64 and
SHA-256 cover a **complete command V14 plus its required ordinary context V1**,
not the payload draft's V13 encoding. The file SHA-256 is
`5dea158b020add3d272a31ff6df2086ba686dd47cbfb9f0dd5e3ed181a1d4fa6`.
The complete source CRC64 is `fd57f06a0af3b590`; the tombstone's own CRC64 is
`b648b267a82908d3`. Exact stored bytes and checksums survive SQLite reopen.

The tombstone grammar remains V2: its cryptographic original-command digest was
already a field. The shared log/receipt validator now accepts an opaque complete
identity for read-only inspection; an owner-local test adapter exercises the
same abandonment transaction, chain and compaction machinery. Tests reject a
substituted complete source with the same CRC64 and verify historical receipts
against a later checkpoint after prefix pruning and epoch advancement. This is
candidate integration evidence, not production V14 log writing or applied-V14
decoding. All existing source-V1/command-V13 and tombstone-V2 literals remain
unchanged. The source-carrier integration below consumes this complete identity;
production pending/apply/recovery integration is still required before activation.
The live format vector above is unchanged.

### Complete abandonment source V2 — 2026-11-08

The private integration source advances to V2 and retains complete command V14
with ordinary context V1. Tombstone/receipt authentication uses that complete
identity during preparation and apply, never the V13 payload draft. Only an
ordinary `CommitStreamPart` is admitted; the decoder checks this before decoding
context, rejecting recursive source-bearing aborts without walking the nesting.
Source V1 is rejected, not an alternate supported representation.

Append-only metadata-only specimens:

- `pg_store/testdata/staging_abandonment_source_v2_command_v14_context_v1.hex`:
  1,731 decoded bytes; file SHA-256
  `d845b85092ca5f3887cdcd7f5bc523f9d13c9282c0e121f64a82d0523da57504`.
  The nested complete-command CRC64 is `9a9be703ae747975`.
- `pg_store/testdata/staging_context_carrier_v14_context_v1_source_v2.hex`:
  complete source-bearing cleanup, CRC64 `77b79bc3eda9dc01`, command SHA-256
  `1e882ef9aa670ce67ed5b2f3d5efec444a1c1c0e07e8c443f94f02722b2b40d0`;
  file SHA-256 `72e5351e18a350e6bfd2ea2a586de05291bc548f4ac2d1fa87f38f76932d72de`.

All preceding fixtures remain unchanged. Tests reject the exact V1 source and
its original complete V14 cleanup composite at the nested source-version check,
and reject genuinely linked V13 tombstones before custody mutation. There is no
new production writer, format fallback, schema/checkpoint change or extra fsync.

### Candidate complete retained-log response — 2026-11-08

`pg_store/testdata/complete_log_range_rpc_v36_command_v14_context_v1.hex`
appends an exact framed composite containing one abandoned and one applied row:
storage RPC **v36**, complete applied command **v14**, required ordinary context
**v1**, and abandoned-record **v2**. File SHA-256 is
`65f14a04fd57f08cdc33fce4cd9f92c83e7c5fd0a5090dd1e434ade0416cd57f`.
The retained-entry field order, optional digest arms and applied/abandoned tags
are unchanged; an independently versioned command occupies the existing byte
field, so this appends a composite rather than advancing the outer RPC version.
All previous command, tombstone and response specimens remain unchanged.

The wire parser borrows bounded opaque bodies and does not mint commands. The
PG-store-owned request scope decodes only complete V14, retains its context and
validates PG/epoch/range/order/hash linkage. Candidate per-item capacity is
4 MiB + 32, with a fixed 16 MiB cumulative command-byte budget and 31-entry cap;
headers remain bounded separately. The live V13 response decoder and installed
dispatch are unchanged and reject this applied specimen. This is framed-codec
evidence, not an installed/authenticated RPC or recovery-admission claim.

The subsequent installed-reader integration tests the same composite grammar
through authenticated Unix requests and signed responses, selected only by a
private unit-test server switch. Review separated the validation-budget signal
from generic capacity exhaustion in RPC v37, as recorded above. A subsequent
review replaces geometric reduction with the request-bound hint below, without
interpreting diagnostic strings. A successful opaque page retains the actual
read interval and its complete contexts; it does not authorize recovery/apply.
Live command dispatch remains V13 until coordinated activation. The v36 complete
response above remains immutable; its v37 composite is appended, not substituted.

The installed complete **hash** adapter also reuses the existing scalar
successful request/page grammar. The server validates
complete contexts before projecting hashes, bounded by 4,096 positions and
16 MiB of encoded commands per attempt. Its client shares one covered-prefix retry
and the immutable transport deadline with entry reads, then validates count,
range, order, genesis and adjacent links against the actual reduced interval.
The opaque result retains scope and covered range even when empty or sparse;
it is a peer observation, not a complete-prefix or recovery-admission proof.
Only explicit owner-local test selection enables the complete handler.

Within the single pending RPC **36 → 37** transition, the complete entry/hash
response grammar now reserves the impossible leading page count `0xffffffff`
for a fixed-size validation-budget outcome: operation kind (`u16`), the exact
32-byte range request (node/epoch/PG/first/last), then safe covered end (`u64`),
all little-endian. The 46-byte outcome uses the ordinary authenticated transport
payload envelope; it is not a successful page or a resume cursor. The client
compares all request fields, requires `first <= covered_end < last`, and retries
that prefix at most once under its original deadline. A second hint returns
error 28 rather than repeating expensive validation. Generic errors, including
unstructured code 28, never permit retries. The original successful page and
error-code encodings are unchanged; independent literal entry/hash outcome
specimens in `storage_rpc/complete_log_budget_tests.rs` pin the new grammar.
This folds review corrections into the already pending v37 transition, preserving
all committed v36 and earlier evidence. No schema, command, checkpoint,
authentication version, transaction or fsync changes.

The subsequent installed complete checkpoint/compaction adapter is likewise
test-selected, not a format switch. It reuses checkpoint V8 and the existing RPC
export/record/compact payloads, binding the exact PG and requested epoch before
maintenance. Pending custody remains a barrier; complete log rows become exact
terminal receipts through the existing compaction transaction. This adds no
ordinary-path write/fsync and does not resolve checkpoint transfer size or
aggregate-memory limits. Live startup/dispatch selection remains coordinated
integration work.
The request scope alone is read-only authority: recording and compaction also
require the maintenance owner's opaque Active-primary mutation token, bound to
the exact store/subject/operation and live serialization. Its captured route
lease is rechecked at the transaction's final pre-write boundary. This is an
in-process capability change, not another durable or wire-format transition.

Complete pending inspection retains the existing pending-envelope response
grammar: presence byte, optional CRC64/u32 length/command bytes, then the
publication-start byte. Its candidate parser admits the complete command bound,
rejects oversized lengths before body access, and returns only borrowed framing
to the PG-owned decoder. The existing global response frame limit already
accommodates this bound; no live request cap or format version changes here.
`pg_store/testdata/complete_pending_rpc_v37_command_v14_context_v1.hex` appends
an exact response-payload composite using the frozen complete ordinary command.
Independent literal flags/outer-header and exact-at-cap framed tests cover the
framing. Previous current-command fixtures are unchanged; current and complete
command decoders continue to reject each other's present-command responses.

Exact applied-peer inspection also preserves the existing command-request outer
grammar (node, epoch, PG, CRC64, u32 length, command) and applied-hash outcome
grammar. Its per-kind frame cap admits complete-command capacity plus that fixed
overhead; the production decoder still rejects V14 until activation. The bounded
parser returns borrowed untrusted bytes to the context owner. Exact-at-cap and
cap-plus-one admission are tested independently of semantic command validity.
`pg_store/testdata/complete_applied_rpc_v37_command_v14_context_v1.hex` appends the
exact query composite. No predecessor fixture or version is changed.

Exact abandoned-peer inspection shares that same request grammar and frozen
RPC-v37/command-v14/context-v1 query specimen. Its per-kind cap now admits the
same complete-command capacity; production decoding remains current-only.
The existing boolean-outcome response grammar is unchanged, with independent
literal `00 00` (false) and `00 01` (true) canaries. Both read-only message kinds
have exact-at-cap and cap-plus-one admission coverage. No new format version or
replacement historical specimen is required for this shared grammar.

Complete application/abandonment acceptance inspection uses that same bounded
request grammar and exact query specimen on the existing two acceptance message
IDs. Both per-kind caps admit complete carrier capacity plus fixed overhead.
Independent literal response tags `01` (next position) and `02` (exact terminal),
typed conflict-subject validation and exact-at-cap/cap-plus-one tests pin the
unchanged outcome/framing grammars. The question is the authenticated RPC message
kind, not a caller-provided field inside the command. Production decoding remains
current-only; no predecessor evidence or version changes in this slice.

### Candidate complete publication payload V1 — 2026-11-09

`storage_rpc/complete_publication.rs` owns a new, not-yet-selected payload
contract. Its request is little-endian u16 version 1, mandatory u64 conservative
wall cutoff, then node u32, epoch u64, PG u32, command CRC64 u64, length u32 and
complete command bytes. The cap is `MAX_COMPLETE_COMMAND_BYTES + 38`. The bounded
framing parser borrows bytes; only the context owner decodes command authority.
The fixed 58-byte success acknowledgement is version u16, node u32, epoch u64,
PG u32, log index u64, and the complete command's 32-byte SHA-256. It confirms
the exact publication-start marker, not application or cleanup authorization.

Independent literal outer-grammar tests pin both encodings. These complete
composites are appended under `pg_store/testdata/`:

- `complete_publication_payload_v1_command_v14_context_v1.hex`
- `complete_publication_confirmation_v1_command_v14_context_v1.hex`

The latter pins command SHA-256
`5c1438e559d8e1dd4a19e1f6808e6693645dc489063c10cbf0835a979a1115f8`.
No previous specimen is replaced. Unknown versions, truncation, trailing bytes,
resealed retired commands/unknown contexts and crossed identities are rejected.
Payload tests cover exactly the cap and one byte over. Installed per-kind frame
admission and complete-frame evidence were added in the integration below.

This is not a compatible extension of the existing deadline-less publication
request/state response. Production dispatch still uses the preceding grammar;
the owner-local complete selector uses this payload, with no fallback. The
per-kind cap increase belongs to the already-pending RPC 36-to-37 transition.
Selection requires strict replacement of the request/response grammar. Future
incompatible edits to this independently tagged payload advance its version and
append evidence; changed containing framing/interpretation also advances its
containing RPC version under the one-transition-per-commit rule. Its command and
context remain separately versioned composite dependencies.

The installed candidate's request cap is pinned at
`MAX_COMPLETE_COMMAND_BYTES + 38` (exact-cap acceptance and cap-plus-one rejection
through request frame admission). Appended files under `storage_rpc/testdata/`:

- `complete_publication_rpc_v37_payload_v1_command_v14_context_v1_request.hex`
- `complete_publication_rpc_v37_payload_v1_command_v14_context_v1_response.hex`

These retain literal complete frames including outer CRC64 and the response's
success envelope. Tests compare the writer and decode the frozen bytes, and
reject correctly resealed outer versions 36/38. The earlier bare payload and
confirmation specimens remain immutable. Authenticated Unix tests cover the
installed admission/marker/confirmation path; this does not select production
publication or establish owning-client transport-loss handling.

### Candidate complete application payload V1 — 2026-11-09

`storage_rpc/complete_application.rs` adds the owner-test-selected application
request/confirmation grammar on message ID 31. Live dispatch remains current-only;
there is no missing-context/deadline fallback. This shares the pending RPC
36-to-37 transition, not a second version advance within that uncommitted slice.

The request is literal `APLY`, little-endian u16 version 1, mandatory conservative
absolute wall cutoff u64, then node u32, epoch u64, PG u32, complete CRC64 u64,
length u32 and complete command bytes. Its exact frame-admission cap is
`MAX_COMPLETE_COMMAND_BYTES + 42`. The 96-byte confirmation is literal `APLD`,
version u16, node u32, command epoch u64, PG u32, command index u64, complete
SHA-256 (32 bytes), followed by the existing 34-byte replica-state encoding.
The latter carries epoch, applied index, independently tagged log hash V1 and
canonical state digest V10. The prefix must cover the confirmed position in the
same epoch; it may be later during exact replay. Purpose tags prevent a
publication-marker acknowledgement from substituting for application evidence.

Appended immutable composites:

- `pg_store/testdata/complete_application_payload_v1_command_v14_context_v1.hex`
- `pg_store/testdata/complete_application_confirmation_v1_command_v14_context_v1_state_v10.hex`
- `storage_rpc/testdata/complete_application_rpc_v37_payload_v1_command_v14_context_v1_request.hex`
- `storage_rpc/testdata/complete_application_rpc_v37_payload_v1_command_v14_context_v1_state_v10_response.hex`

Tests compare writers with the literal payloads/frames, decode them, and reject
truncation, trailing bytes, wrong purpose/version, unsupported proof tags,
crossed command identity, retired command/unknown context encodings and correctly
resealed outer versions 36/38. Exact-at-cap and cap-plus-one request admission
are pinned. No historical payload, frame, digest or schema evidence is replaced.
Sender custody and live selection remain separate integration gates.

### Candidate complete-slot retirement payload V1 — 2026-11-10

`storage_rpc/complete_retirement.rs` defines bounded untrusted framing for the
closed terminal sender. Receiver admission/dispatch is now integrated under the
owner-test complete selector; live ID 19 still rejects this grammar through its
legacy decoder. No fallback is added. The cap change is
part of the pending RPC 36-to-37 transition, not a second version advance.

The request is literal `RTIR`, little-endian u16 version 1, mandatory conservative
absolute wall cutoff u64, then node u32, epoch u64, PG u32, complete-command CRC64
u64, length u32 and complete command bytes. Its frame cap is
`MAX_COMPLETE_COMMAND_BYTES + 42`. The 62-byte acknowledgement is literal `RTOK`,
version u16, node u32, epoch u64, PG u32, index u64 and complete SHA-256 (32 bytes).
Purpose/identity validation prevents another operation's success substituting for
retirement. Framing alone is not evidence of terminal completion or cleanup authority.

Appended immutable composites:

- `pg_store/testdata/complete_retirement_payload_v1_command_v14_context_v1.hex`
- `pg_store/testdata/complete_retirement_confirmation_v1_command_v14_context_v1.hex`
- `storage_rpc/testdata/complete_retirement_rpc_v37_payload_v1_command_v14_context_v1_request.hex`
- `storage_rpc/testdata/complete_retirement_rpc_v37_payload_v1_command_v14_context_v1_response.hex`

They pin complete-command SHA-256
`5c1438e559d8e1dd4a19e1f6808e6693645dc489063c10cbf0835a979a1115f8`,
outer CRC64 and the response success envelope. Tests compare writers to literals,
reject wrong purpose/version/subject, truncation/trailing bytes and resealed outer
versions 36/38, and pin exact-cap/+1 frame admission. No predecessor evidence is
edited. Future incompatible edits advance this payload's version and append
evidence; changes to containing framing/interpretation also advance the containing
RPC version under the one-transition-per-commit rule.

The subsequent receiver integration consumes these unchanged specimens, binds the
absolute cutoff once before context validation, and produces the acknowledgement
only after admitted exact-slot retirement commits. Authenticated Unix/TLS tests
cover lost reply, exact absence, restart/compaction and pre-effect expiry; these do
not advance formats or select live production dispatch.

### Candidate unstarted-primary abandonment payload V1 — 2026-11-11

`storage_rpc/complete_abandonment.rs` adds the independently purpose-tagged
`ABND` request and `ABOK` confirmation. Field widths and ordering match the
retirement family above: request version u16, mandatory conservative absolute
wall cutoff u64 and the complete command frame; confirmation version u16, node,
command ID and complete-command SHA-256. The maximum request is
`MAX_COMPLETE_COMMAND_BYTES + 42`; confirmation is exactly 62 bytes. Frame ID 28
initially used this cap (subsequently raised for replica framing below) as part
of the pending RPC **36 → 37** transition, not another
advance within the same uncommitted integration. No old fixture is changed.

Four new literal composites freeze the new family (paths relative to
`crates/storage/src`; hashes cover the complete fixture files):

| Specimen | SHA-256 |
| --- | --- |
| `pg_store/testdata/complete_abandonment_payload_v1_command_v14_context_v1.hex` | `9259e3d9e2846958f8388b22ac98e42dfe7304243b0efb3ad9f315271afb69c6` |
| `pg_store/testdata/complete_abandonment_confirmation_v1_command_v14_context_v1.hex` | `202ab178b3bed3a3db85fe7b6a271aad8bc0ed3e3434fc81900963d5e096f9ac` |
| `storage_rpc/testdata/complete_abandonment_rpc_v37_payload_v1_command_v14_context_v1_request.hex` | `cd114d3196d7c99824a0f18072ab9e78d02370a7fdebb1e2d885ace6c2967217` |
| `storage_rpc/testdata/complete_abandonment_rpc_v37_payload_v1_command_v14_context_v1_response.hex` | `3830849d94db814a5ae41b4d6fb772bb8d5ccfae696ca7d4567a75e6285fd9d3` |

Tests compare production encoding with these literals, pin outer checksum and
success-envelope bytes, reject truncations/trailing data and crossed
purpose/version/identity, and require exact-cap acceptance and cap-plus-one
rejection. Framing is not authority: the owner-test-selected receiver separately
requires the admitted primary section, exact unstarted pending context and
captured deadlines before recording a tombstone. Live dispatch rejects this
grammar. Confirmation does not authorize replica abandonment, slot retirement,
resource release or cleanup.

### Candidate settled-witness inspection V1 — 2026-11-13

`storage_rpc/complete_settled_prefix.rs` adds a bounded read-only candidate grammar
on frame ID 15 (`MetadataCommandReplicaState`). The 58-byte request is version
u16, conservative absolute wall cutoff u64, node u32, epoch u64, PG u32 and
canonical-topology SHA-256. The 92-byte success payload echoes those exact bytes
and appends the existing 34-byte typed replica-state carrier (epoch/index,
log-hash V1 and state-digest V10). Topology hashing uses the fixed domain
`argmin.settled-witness-topology.v1` and canonical ascending little-endian u32 PGs.

This slice initially advanced the frame cap 16 → 58 bytes in the pending RPC
**36 → 37** transition; the primary-window grammar below raises the shared frame
cap further without changing the witness's exact 58-byte decoder. Live dispatch
still requires its raw 16-byte request; only explicitly
selected complete-command owner-test servers accept the new grammar. Neither
side interprets the other grammar as a fallback. This is inspection, not proof of
physical authority. No historical frame, raw-state specimen or nested state
version is rewritten.

New literal framed evidence (paths relative to `crates/storage/src`; hashes cover
the complete fixture files):

| Specimen | SHA-256 |
| --- | --- |
| `storage_rpc/testdata/settled_witness_rpc_v37_payload_v1_request.hex` | `f41b6a2f8afbd8117ee11218e7d293c0744ba5d3e5a1cac57988cd3684d337bd` |
| `storage_rpc/testdata/settled_witness_rpc_v37_payload_v1_state_v10_response.hex` | `31f20b892fd06b8eed73497d035e50895d0c0ca623e87d4ec5c10adfd011257b` |

The codec tests pin payload/frame/checksum/success-envelope bytes, reject crossed
subject/cutoff/topology/prefix version, truncation and trailing data, and require
exact-cap admission and cap-plus-one rejection. Installed authenticated Unix/TLS
tests separately exercise the admitted witness path and its bounded waits.

### Candidate primary-window inspection V1 — 2026-11-13

`storage_rpc/complete_window_primary.rs` adds `WPRI`/`WPOK` purposes to candidate
frame ID 15. Requests contain magic4, the unchanged 58-byte witness route/cutoff
header, descriptor length u32 and the bounded immutable introduction/append V1
descriptor. The exact frame cap is **16,450 bytes**, including the 16 KiB
descriptor cap. The 133-byte success payload is reply magic4, the unchanged
92-byte route/prefix response, descriptor SHA-256, witness-present byte and
witness node u32 (zero when absent). Node zero with presence true is distinct
from singleton absence. The descriptor is descriptive only; it cannot install
commands or authorize physical effects.

This appends to the same pending RPC **36 → 37** transition without changing
witness, raw-state or descriptor specimens. Owner-test selection is still
required; live dispatch rejects this grammar. New complete literal fixtures
(hashes cover fixture files, paths relative to `crates/storage/src`):

| Specimen | SHA-256 |
| --- | --- |
| `storage_rpc/testdata/primary_window_rpc_v37_descriptor_v1_request.hex` | `066022d37c5d589ce5184cdaef2ed3522f7d8d2399bb00ad8e87d4a88575e175` |
| `storage_rpc/testdata/primary_window_rpc_v37_descriptor_v1_state_v10_response.hex` | `ecf2c83d827a8db9e14b05828b736dfa4ffc932244212111cbb5d06fb8b82910` |

Tests independently pin framing/checksum bytes, exact request and response
bindings, cross-purpose rejection, singleton-versus-node-zero identity and
exact-at-cap/one-byte-over framing. Installed Unix/TLS tests separately validate
the same held section, admission, deadlines and durable window correspondence.

### Candidate Direct PUT file-binding inspection V1 — 2026-11-13

`storage_rpc/complete_window_primary.rs` appends `DPRI`/`DPOK` purposes to
candidate frame ID 15. Their grammar and caps are identical to primary-window
V1 above, but the receiver additionally checks the Direct PUT target, live
original issuer and fixed generation reservation inside the same read snapshot.
The response remains observational: it cannot authorize file writes. Request
and response purpose checking is bidirectional; `WPRI`/`WPOK` cannot satisfy
this exchange. Live dispatch still rejects the candidate payloads.

This is part of the pending RPC **36 → 37** transition. Existing primary-window,
witness and stream-allocation specimens are unchanged. New exact framed
composites (paths relative to `crates/storage/src`; hashes cover fixture files):

| Specimen | SHA-256 |
| --- | --- |
| `storage_rpc/testdata/direct_file_primary_rpc_v37_descriptor_v1_request.hex` | `bd4598321ac11fac26f26f2e77bb1720ca10e8c9eb0469b8e09d0e65a1244e49` |
| `storage_rpc/testdata/direct_file_primary_rpc_v37_descriptor_v1_state_v10_response.hex` | `d7187cce29efffabb0d605740b21563de3fe0941e0f69cafa0f9c4a88b40f714` |

Codec tests pin literal bytes/checksums, exact route/descriptor/witness response
binding, truncated and crossed-purpose rejection, and exact-cap admission.
Installed Unix/TLS tests cover the receiver's read-only admission and rejection.

### Candidate stream-window allocation V1 — 2026-11-13

`storage_rpc/complete_stream_allocation.rs` adds `SALL`/`SALR` purposes to
candidate `ObjectStreamSegmentAppendPrepare`. Request: magic4, version u16,
length-prefixed primary-window V1 request, 34-byte replica-state V10 prefix,
and length-prefixed existing append-preparation/SSE-state grammar. The window
retains its original absolute cutoff; the nested preparation must carry an
expected session and no independent effect deadline. Node/PG/epoch and prefix
epoch must agree. Response: magic4, version u16, SHA-256 of the exact request,
and the existing stream-segment record encoding. The sender independently
validates the returned record against its retained window and request.

The allocation payload cap is **147,570 bytes**: 6 + 4 + 16,450 + 34 + 4 +
131,072. The shared opcode's frame cap also admits the bounded stream-file
inspection carrier below; the allocation decoder retains this smaller limit.
Nested limits still apply. This appends to the same pending RPC
**36 → 37** transition; old append-preparation, SSE-state, descriptor and
primary-window specimens are unchanged. Live dispatch rejects the candidate
grammar. These are codec specimens, not evidence of route admission or a grant.

New literal framed composites (paths relative to `crates/storage/src`; hashes
cover fixture files):

| Specimen | SHA-256 |
| --- | --- |
| `storage_rpc/testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex` | `12b0b3aa1f0ec831329328ac5c0e01140838d91e631644950b24c515907f6389` |
| `storage_rpc/testdata/stream_allocation_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_response.hex` | `34d4a63629991d51556bc5723f1ae5f8b2b5df2e3c539adc10448d5084a59b89` |

Tests pin exact frame/checksum/envelope bytes, truncated/trailing/cross-purpose
rejection, request-subject/response-digest binding and exact-cap/one-over framing.
Installed Unix/TLS tests separately exercise actual retained windows and custody.

### Candidate stream-file primary inspection V1 — 2026-11-13

`storage_rpc/complete_stream_file_primary.rs` adds `SFPI`/`SFOK` purposes to
candidate `ObjectStreamSegmentAppendPrepare`. The request is magic4, version
u16, allocation-request length u32, unchanged `SALL` request bytes and a fresh
allocated segment record (no integrity witness). The segment encoding has an
independent 1,024-byte limit. The complete cap is **148,604 bytes**:
6 + 4 + 147,570 + 1,024. Both nested limits remain enforced. The reply is
magic4, version u16 and SHA-256 of the complete inspection request (38 bytes).
It observes exact read-only validation and cannot substitute for `SALR` or
grant file authority. Live dispatch rejects the candidate grammar.

This appends to the pending RPC **36 → 37** transition; no predecessor
allocation/window, command, schema or state evidence is replaced. Literal
framed composites (paths relative to `crates/storage/src`; hashes cover files):

| Specimen | SHA-256 |
| --- | --- |
| `storage_rpc/testdata/stream_file_primary_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex` | `6d78031400d708077f92a7fba46ec64a73e5a1e777d78266bb035f3805be0ea8` |
| `storage_rpc/testdata/stream_file_primary_rpc_v37_payload_v1_descriptor_v1_state_v10_sse_s3_v5_response.hex` | `77e226a82daafd2357ccbd5e93048121c09213f15bc66d22aa9d0024b5fbbaa7` |

Codec tests pin complete frame/envelope/checksum bytes, truncation, trailing
bytes, unsupported purpose/version, request digest and bidirectional allocation
purpose separation, plus exact-cap and one-over frame admission. Installed
Unix/TLS tests independently verify the read-only receiver and its admission.

### Candidate remote append preparation payload V1 — 2026-11-15

`storage_rpc/complete_stream_append_prepare.rs` defines SAPP/SAPR V1. Its initial
codec-only slice did not assign a message kind; the admitted receiver now uses
distinct kind **180**, frontend-only and candidate-selector gated. There is no
magic-based detection inside legacy append requests. Existing RPC-v37 frame
grammars and fixtures are unchanged; the request cap is enforced before dispatch.

Request: magic4, version u16, length-prefixed SART-v1 stream-only receipt carrier.
The nested receiver is the original object-PG primary; route/topology and an
equal-or-shorter absolute cutoff must match the SFPI/SALL allocation provenance.
Segment/session fields match allocation, all k+m receipts are ordered and their
sizes match the encrypted stored geometry. The cap is `10 + SART_MAX`.

Reply: magic4, version u16, full-request SHA-256, then the existing borrowed
complete-command carrier (node u32, epoch u64, PG u32, CRC64 u64, length-prefixed
opaque bytes). The cap is `38 + COMPLETE_APPLIED_MAX`, including request-only
overhead above maximal complete-command bytes. The response decoder checks exact
request digest and primary/epoch/PG; the body is borrowed, not context-decoded.
This does not establish receipt authenticity, durable state, matching command
semantics or installation authority. Those remain consuming sender/admitted
receiver responsibilities before activation.

Frozen **unframed** specimens (not installed-server evidence):

| Literal under `storage_rpc/testdata/` | Bytes | SHA-256 |
| --- | ---: | --- |
| `stream_append_prepare_payload_v1_request.hex` (SART1/SFPI1/SALL1/descriptor1/state10/SSE-S3-5) | 1109 | `ebeeeed3987b31acfcd6491fb583588fb39ff20c8dd1ca56c98de09634670ecd` |
| `stream_append_prepare_payload_v1_reply.hex` (deliberately untrusted opaque body) | 92 | `0655dac7d2d31a50df9cf90d6d82213ebfccc2af0c0e4d95f1e7af891554b946` |

These specimens append evidence; they replace no historical payload or frame.
The exact-cap response regression pins borrowed framing, not an installable
maximal command. The tests independently cover both stream targets and crossed
subjects, cutoffs, receipts, purposes, versions, lengths and response identities.

The receiver's framing test additionally pins RPC-v37/request-ID-17 composites
of these unchanged payload specimens (the reply uses the success envelope).
Their SHA-256 values are `098a4beff69632e084c498b98c7b86a27f29d12449a0ad7e80a930e829dfddcd`
(request) and `0321266c1c5fb51de332f357341004e72f6a46c9082e80f090e80537a7b092f7`
(reply).
Installed Unix/TLS receiver tests separately validate admitted read-only capture;
the deliberately opaque frozen reply is not an installable command specimen.

### Candidate remote append installation payload V1 — 2026-11-15

`storage_rpc/complete_stream_append_install.rs` adds SAPI/SAIC V1 on distinct
kind **181**, frontend-only with Progress admission. This extends the same
uncommitted RPC **36 → 37** transition; all predecessor fixtures remain intact.
Production dispatch returns unsupported until coordinated activation.

SAPI is magic4, u16 version, u32 preparation length, exact SAPP V1 preparation,
then the existing complete-command carrier (node/epoch/PG/CRC64/length/bytes).
Both carriers must name the same primary/epoch/PG. The total admission cap is
`10 + SAPP_MAX + COMPLETE_APPLIED_MAX`, not merely the command limit. SAIC is
magic4, u16 version, SHA-256 of the entire SAPI request. There is no wire outcome
claiming definitive nonacceptance: callers must retain uncertainty after errors.

The codec test freezes an append-only composite from literal SAPI header bytes,
the existing 1,109-byte `stream_append_prepare_payload_v1_request.hex`, and a
literal borrowed command carrier containing `opaque context`. Its exact
1,161-byte request SHA-256 is
`7288fee2e3c7d4710031fd103894ea8114c04682f59a472d60d0814ce3ca1980`;
the independent literal SAIC response pins that digest and purpose/version.
This is framing evidence, not a valid installable-command specimen. Installed
Unix/TLS tests use receiver-captured complete commands separately. Tests cover
truncation, crossed routes, wrong purpose/version, changed-command reply binding,
maximal complete-command framing and exact/one-over framed admission.

### Candidate Direct PUT snapshot request/reply V1 — 2026-11-15

`storage_rpc/complete_direct_snapshot.rs` adds DSNP/DSNR V1 on distinct kind
**182**, frontend-only with Progress admission. This extends the same
uncommitted RPC **36 → 37** transition; no predecessor evidence is rewritten.
Live dispatch remains unsupported. Candidate-test servers now select a read-only
admitted receiver and consuming sender; live publication remains gated.

DSNP contains magic4, u16 version, u32 acknowledgement-carrier length and exact
SART V1 bytes restricted to Direct provenance. DSNR contains magic4, u16 version,
SHA-256 of the entire DSNP request, u32 snapshot length and borrowed snapshot
bytes. The snapshot remains the existing untagged direct-commit storage snapshot
grammar: incompatible changes to it must advance this containing payload version
alongside its existing RPC dependants. Descriptor and SART remain independently
versioned; nested changes require append-only composite evidence.

The test freezes literal DSNP/SART framing around the independently frozen
417-byte Direct PUT descriptor V1, plus three ordered receipts. The complete
557-byte request SHA-256 is
`09ef5cd13999ef1bb54134e3af4a437837ebe8b0b14da51742f59241b837bafc`.
The literal DSNR reply contains that digest and the six-byte all-absent snapshot.
These are framing specimens, not a claim of durable receipt or session authority.
Request/reply decoding validates lengths before nested allocation; replies remain
borrowed. The response cap includes its header and the six-byte success envelope
within the existing 64 MiB RPC payload cap, preserving the transport budget for
displaced multipart manifests rather than limiting them to a segment size.
The request cap is **17,017 bytes**, accounting only for the Direct variant's
16 KiB descriptor and 32 fixed-size receipts, not the stream carrier's larger cap.

### Candidate UploadPart terminal-installation framing V1 — 2026-11-24

`storage_rpc/complete_stream_part_install.rs` adds SUIQ/SUIC V1, now carried on
frontend-only Progress kind **195** by the test-selected admitted receiver.
Live dispatch remains unsupported. SUIQ is
magic4, u16 version, u32 preparation length, original SUTQ preparation bytes and
the borrowed complete-command request grammar. Node/PG/epoch must match the
preparation's snapshot route. Its bound includes both preparation overhead and
the maximum complete command. SUIC is magic4, u16 version and SHA-256 of the
entire SUIQ request (38 bytes). It is a positive confirmation format, never
proof of nonacceptance or standalone installation authority.

`complete_stream_part_install_tests.rs` appends independent literal framing
around unchanged SUTQ1/SUSQ1/descriptor1/state10/SSE-S3-5 specimens and an opaque
command carrier. Checksum-absent/present requests are 1,767/1,779 bytes, with
SHA-256 respectively:

- `1d1e1eb7e37a4259516dd2f05b7d0e61cfabac89113b441c910e858532a2d22a`
- `282a8e7fb93a486819d7512c89ca3bcb63e358cc1b7a444e3e0e6b1944583833`

The exact confirmation specimens independently pin these literal digests. No
existing evidence is rewritten; future nested version advances append new
complete composites. These bytes do not establish durable snapshot/proof custody.

The receiver slice appends literal outer-v37/kind-195 frame headers, lengths and
CRC64 around these unchanged bodies. The checksum-absent/present request frames
are 1,819/1,831 bytes; both success frames are 96 bytes, including the literal
six-byte success envelope. Exact-at-cap and one-byte-over framed admission are
pinned separately. This extends the existing uncommitted RPC 36 → 37 transition,
not an additional writer-version or durable-schema bump.

### Candidate UploadPart terminal-preparation framing V1 — 2026-11-24

`storage_rpc/complete_stream_part_prepare.rs` adds SUTQ/SUTR V1. The admitted
receiver slice adds frontend-only Progress kind **194**, selected only by
candidate tests. The codec itself is not command-minting authority. SUTQ is magic4, u16 version,
u32 length plus SUSQ request, snapshot SHA-256, u64 size, u64 plaintext CRC64,
optional checksum (u8 tag, optional u32 length/bytes) and the existing reservation
proof grammar. SUTR is magic4, u16 version, complete-request SHA-256 and the
borrowed complete-command request grammar. The original request supplies all
upload/session/encryption identity; the receiver must revalidate durable facts
and retain storage-generated preparation identity before installation.

Untagged nested proof/checksum layout is frozen by V1; incompatible changes must
advance the carrier. Tagged nested advances append complete version-vector
fixtures. No outer RPC or durable schema changes here. The response bound includes
the six-byte success envelope within the transport maximum.

New immutable files under `storage_rpc/testdata`, prefix
`stream_part_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_`:

| Suffix | Bytes | SHA-256 |
| --- | ---: | --- |
| `request_no_checksum.hex` | 1,715 | `93722334e373267b42cda4912aa4a05a599a03669bd9e5a23a6c258371d9053e` |
| `reply_no_checksum.hex` | 80 | `98ef58b97fb93793dac3098624e077544dded7ebcc2c28f88b555182e80b08aa` |
| `request_checksum.hex` | 1,727 | `3ce2c400e0c726e32bb06b3976456fb740b8e57fc57b9d3157f47a7220292904` |
| `reply_checksum.hex` | 80 | `7e42eb4b589ed052e0e3c8a06bec6549635b4fe21e5596b6fb7c8d1f25b5e277` |

The nested SUSR snapshot-body digests are independently pinned:
empty `415f0135fa576013957d46d7036956d38797733545492a6877018938bdb79721`;
populated `b235bd269cfe73f2a05f37e572f3cb9cf112ed15a002fab65cce585c53048ad2`.
These are metadata-only descriptions and opaque response bytes, not proof of
payload encryption, durable admission or a prepared command. Existing fixtures
remain unchanged.

`complete_stream_part_prepare_framed_admission_and_composites` appends exact
outer-v37/kind-194 frames from independent literal headers and these unchanged
body files. It pins checksum-absent/present request frames of 1,767/1,779 bytes
and both 138-byte success replies, including the literal success envelope and
outer CRC64. It also exercises framed request admission exactly at the cap and
one byte over it. The admitted receiver rederives the terminal command and
retains its request/command SHA-256 in the original held section before replying;
this adds no durable schema or writer-version change and does not select live
publication.

### Candidate UploadPart snapshot framing V1 — 2026-11-24

`storage_rpc/complete_stream_part_snapshot.rs` adds SUSQ/SUSR V1, initially as an
unselected candidate codec. The admitted-receiver slice adds frontend-only
Progress kind **193**, selected only by candidate tests. The receiver validates
durable owner/window/prefix state under Active admission and a held primary
section. The consuming candidate sender retains the exact session and cutoff;
decoding does not mint authority or renew the original cutoff. Live dispatch
stays unsupported.

SUSQ is magic4, u16 version, u32 length plus WPRI route/descriptor, 34-byte replica
state, u64 part generation, u32 length plus session, and u32 length plus MPU.
SUSR is magic4, u16 version, full request SHA-256 and u32 length plus the existing
UploadPart finalization snapshot grammar. Session/MPU/part-generation and
selected/displaced subject correspondence is checked in both directions. The
MPU record is exact; stable session identity permits only existing renewable
proof-lease differences. No authority cutoff is renewed.

The untagged session/MPU/snapshot grammar is frozen by V1; an incompatible change
requires a carrier version advance. Independently tagged nested changes append
complete version-vector evidence. New immutable files under `storage_rpc/testdata`
use prefix `stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_`:

| Suffix | Bytes | SHA-256 |
| --- | ---: | --- |
| `request.hex` | 1,519 | `6e4fdf1df2d52e84597de863258910aa48c14cbbf315e142403fe1f846a45957` |
| `empty.hex` | 889 | `aad149abe0ebad55a3f452f2cf2b84048ee85557521ba4c4427df168653be9a8` |
| `populated.hex` | 1,429 | `b81590af4f7661efbad237d595eaed12c64774c74c3cb19fb449e806e9492448` |

These are metadata-only wire specimens, not payload-encryption or durable-grant
evidence. Old specimens are unchanged. Tests separately cover provisional SSE-C,
optional metadata and malformed correspondence. Nested request records retain
the 2 MiB command bound individually; the aggregate request accounts for both
records, the window and prefix. The response remains within the 64 MiB RPC cap,
including its 42-byte header and six-byte success envelope. The receiver slice
appends complete RPC V37/kind 193 composites for request ID 17 using independent
literal frame headers/checksums and success-envelope bytes plus those unchanged
body specimens. Their frame sizes are 1,571, 947 and 1,487 bytes respectively.
Framed admission accepts exactly the derived request cap and rejects one byte
beyond it. No prior specimen, outer frame grammar or durable schema changes.

### Candidate streamed-PUT snapshot framing V1 — 2026-11-22

`storage_rpc/complete_stream_put_snapshot.rs` introduces SPSQ/SPSR V1 on distinct
frontend-only Progress operation **189**. This extends the same uncommitted RPC
**36 → 37** transition without changing a persisted schema or prior specimen.
Candidate-test dispatch selects the admitted read-only receiver; live dispatch
remains unsupported. The consuming sender retains original session identity,
custody and cutoffs, with exact-request correspondence on retries. Its integration
changes no framing or frozen specimens; decoding is not authority to load,
publish or clean payload.

SPSQ is magic4, u16 version, u32 length plus WPRI request (route and descriptor),
34-byte replica state, u64 generation, and u32 length plus exact PUT session.
SPSR is magic4, u16 version, SHA-256 of the complete SPSQ, and u32 length plus the
existing stream-finalization snapshot grammar. The complete session's stable
identity and generation must match on both response encoding and decoding;
staged segments and displaced metadata must retain the same object/session
subjects. Prefix epoch/nonzero index, PUT/InProgress state and a nonzero absolute
cutoff are checked in both directions. Durable descriptor, geometry and primary
authority checks remain the admitted receiver's responsibility.

The untagged session/snapshot grammar is frozen by this payload version; an
incompatible change requires advancing SPSQ/SPSR as well as other affected
carriers. Independently tagged descriptor/state/SSE changes instead append their
complete version-vector specimens. The literal files
`stream_put_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_{request,reply}.hex`
retain the 749-byte request (SHA-256
`593b4b91827a69551f935e63b1e87ee9efc4d801dcc5076c304073c09fb222ff`)
and 267-byte empty-manifest response (SHA-256
`4469ca0f7e120311bf5e96297ef013474b831ef8d31a3cfb84ed0c5aecc4bdc9`).
No predecessor fixture is replaced. These are wire-only specimens, not evidence
that their session/descriptor was loaded from a durable owner.
The admitted-receiver slice appends complete RPC V37/kind 189 composites using
literal frame headers/checksums and those unchanged payload specimens (request
ID 17). Framed request admission accepts exactly its derived cap and rejects one
byte beyond it before payload decoding.

Session framing uses the existing 2 MiB command bound with descriptor/prefix
overhead additional to it. The response preserves the existing 64 MiB transport
budget, subtracting the 42-byte request-bound header and six-byte success envelope
before nested decoding. This is neither a new PG-size guarantee nor a solution
to the separately tracked checkpoint-transfer limitations.

### Candidate parked streamed-PUT abort installation framing V1 — 2026-12-01

RPC v37 kind 201 uses the unchanged SPSQ v1 request (descriptor v1, replica
state v10, SSE-S3 v5). It is selected by message kind, never by examining a
legacy abort or snapshot body. A successful `PAIC` v1 reply binds SHA-256
of the exact request to a bounded complete-command carrier. The receiver
constructs the ordinary abort under the held primary section, pins the
request and command digests before insertion, and rederives the command
at the SQL boundary. The reply is installation evidence only.
Before accepting it, the sender reads the validated unstarted slot on
the same held section and compares the complete command and checksum.

The test `complete_parked_put_abort_v1_frozen_frames_and_binding` appends
literal v37/kind-201 request and response frame headers and CRC64s, the
existing frozen 749-byte SPSQ request, and a 67-byte literal PAIC payload
with a one-byte command framing specimen. No prior specimen or wire
grammar is changed. The authenticated Unix/TLS test uses real complete
commands. Dispatch remains test-selector-only.

### Candidate parked UploadPart abort installation framing V1

The test build reserves kind 202 for the candidate, using v37 framing; the
production kind registry does not accept it. Its
request is the unchanged SUSQ v1 UploadPart snapshot grammar (descriptor
v1, replica state v10, SSE-S3 v5). The test-selected, frontend-only Progress
operation builds a proof-free abort on the held current-primary section.
`TAIC` v1 is distinct from PUT's `PAIC`: it binds the SHA-256 of the exact
SUSQ request to a bounded complete-command response. The reply confirms
installation only. No PUT-abort or snapshot specimen changes.

`complete_parked_part_abort_v1_frozen_frames_and_binding` pins the candidate
v37/kind-202
headers and CRC64s, the existing 1,519-byte SUSQ specimen, and a literal
67-byte TAIC response with a one-byte carrier framing specimen. The real
receiver regression checks the complete command over authenticated Unix/TLS.
Production registration requires a coordinated frame-version advance.

### Candidate streamed-PUT terminal preparation framing V1 — 2026-11-22

`storage_rpc/complete_stream_put_prepare.rs` defines SPTQ/SPTR V1, now on distinct
frontend-only Progress operation **190** in the uncommitted RPC **36 → 37**
transition. Candidate-test dispatch admits read-only terminal preparation;
live dispatch remains unsupported. SPTQ contains magic4/u16 version,
u32 length plus the original SPSQ, a 32-byte SHA-256 of the canonical nested
stream-finalization snapshot body (not the SPSR/request-digest wrapper), and
u32 length plus `StreamPutCommitInput`. SPTR contains magic4/u16 version,
SHA-256 of the entire SPTQ and the existing complete-command application carrier
(node/epoch/PG/checksum/length/context). Replies must match the requested primary;
the context is borrowed, not decoded into installation authority.

The logical input retains the 2 MiB command bound. The aggregate request cap adds
the complete snapshot request, digest and framing; the response cap adds 38 bytes
to the complete-command carrier and leaves room for the six-byte RPC success
envelope. Valid framing is not durable snapshot validation, AEAD authentication,
or evidence that timestamps were generated by the receiver.

The independent literal composites
`stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_{request,reply}.hex`
freeze a 1,034-byte request (SHA-256
`e33bebbd05a816c9b24074eda93a5da311c7c5339049b55b1e95a04d7860942e`)
and an 80-byte reply (SHA-256
`f2ff59b3e5b85c0f30a8858c6a13d4e49e8dff65a02996dbe43650ba7424f597`).
The reply carries an opaque framing specimen, not an installable command. The
canonical 225-byte snapshot body from the preceding SPSR specimen has independently
pinned SHA-256 `af663453b3a66c21fe5a5b617afc34462d7fe079a48a33775b8a2000b36cf7a2`.

Changes to the untagged commit grammar require a SPTQ version advance; changes
to the untagged snapshot body also require advancing SPSQ/SPSR and this digest
contract. Independently tagged nested formats append new complete version-vector
specimens without rewriting these. No predecessor evidence is replaced and this
slice changes no persistent schema or live RPC version.
The receiver integration appends literal RPC V37/kind 190 frame headers and
checksums around the unchanged payload specimens (request ID 17), including the
reply's success envelope. Direction-aware frame admission accepts exactly the
derived request cap and rejects one byte beyond it before decoding.

### Candidate streamed-PUT terminal installation V1 — 2026-11-22

`storage_rpc/complete_stream_put_install.rs` defines SPIQ/SPIC V1, now assigned
candidate kind **191**, frontend-only with Progress admission. Live dispatch
remains disabled. SPIQ is magic4/u16 version/u32
preparation length/exact SPTQ followed by the complete-command carrier. The
carrier's node/epoch/PG must match the nested snapshot route. SPIC is
magic4/u16 version/SHA-256 of the entire SPIQ request. Its 38 bytes are exact
positive confirmation, not a statement about absence after a failed exchange.

The composite in `complete_stream_put_install_tests.rs` pins literal SPIQ1
header and command-framing bytes around the immutable
`stream_put_prepare_v1_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex`.
It is 1,086 bytes, SHA-256
`038c9230f1bc8575fb1cec2ebbb6f27d1f54801d3adb58214e18eba132503b8c`.
Its SPIC1 bytes are independently literal. The command body is deliberately
`opaque context`, **not** an applied-command format specimen or an installable
terminal. Changes to independently versioned nested formats append new complete
composites; they must not regenerate this evidence from the new writer.

The aggregate cap adds ten framing bytes to the maximum preparation and
complete-command carriers, with both nested caps checked independently. Tests
cover simultaneous maximum logical input/command payload, malformed framing,
crossed request/response bindings and cross-protocol rejection. Receiver
integration appends literal V37/kind-191 frame headers/checksums around the
unchanged 1,086-byte request and 38-byte confirmation, with the latter inside
the six-byte RPC success envelope. Exact-cap framed admission succeeds and one
byte over is rejected before payload decoding. This extends the pending RPC
36 → 37 transition; it changes no durable schema or predecessor specimen.

### Candidate streamed-PUT contender capture V1 — 2026-11-23

`storage_rpc/complete_stream_put_contender.rs` adds frontend-only Progress kind
**192** within the pending RPC **36 → 37** transition. It reuses the complete,
frozen SPSQ V1 request grammar on this distinct operation. SPCR V1 is magic4,
u16 version, SHA-256 of that entire request, then the existing complete-pending
presence/checksum/length/command/publication-marker grammar. A snapshot response
cannot be mistaken for a contender response. Live dispatch remains unsupported.

The existing 749-byte SPSQ specimen remains unchanged. Literal SPCR response
prefix bytes pin its request digest independently of production hashing. Empty
and present/started literals pin the reply grammar; the present A5 sentinel is
framing evidence only, while installed Unix/TLS tests validate real complete
commands and retained custody. Both request admission and maximum complete-command
reply framing are bounded, including the outer success envelope. An incompatible
SPSQ or complete-pending grammar change must advance its owning version and append
the affected composite evidence; no previous fixture is replaced here.

### Candidate UploadPart contender capture V1 — 2026-11-25

`storage_rpc/complete_stream_part_contender.rs` adds frontend-only Progress kind
**196** within the pending RPC **36 → 37** transition. The request reuses the
frozen SUSQ V1 UploadPart snapshot grammar. SPTC V1 is magic4, u16 version,
SHA-256 of the complete request, then the existing complete-pending response.
Live dispatch remains unsupported; only candidate tests select the receiver.

The unchanged `stream_part_snapshot_v1_descriptor_v1_state_v10_sse_s3_v5_request.hex`
specimen has SHA-256
`6e4fdf1df2d52e84597de863258910aa48c14cbbf315e142403fe1f846a45957`.
Independent literal SPTC prefix and absent/present/started replies pin framing
and request binding. The present A5 sentinel tests framing only; installed
Unix/TLS tests exercise real contextual commands and retained finalizer custody.
Exact-cap request/reply admission includes the six-byte success envelope;
cap-plus-one, truncation, trailing bytes and crossed request bindings fail closed.
Nested grammar changes must append version-vector evidence, not replace these
specimens. No durable schema changes are introduced by this operation.

### Candidate Direct PUT terminal preparation V1 — 2026-11-16

`storage_rpc/complete_direct_prepare.rs` adds DTPQ/DTPR V1 on distinct kind
**183**, frontend-only with Progress admission. It extends the pending RPC
**36 → 37** transition without replacing predecessor specimens. Live dispatch
remains UnsupportedOperation. Candidate-test dispatch now selects an admitted,
read-only terminal-preparation receiver. Its consuming candidate sender now binds
the response to retained physical custody, the original held session and opaque
committed-encryption evidence; remote installation and live selection remain gated.

DTPQ carries magic4, u16 version, u32 length plus exact DSNP V1 request, the
32-byte SHA-256 of the canonical prior direct-commit snapshot encoding, u64
segment CRC64, and two length-delimited inputs: provisional object encryption
and the existing logical StreamPutCommitInput grammar. Those untagged enclosing
grammars are versioned by DTPQ; self-describing encryption-state changes require
new complete version-vector evidence. Each input retains the 2 MiB command-payload
budget independently; framing and the bounded DSNP descriptor/receipts are extra.
The response binds SHA-256 of the entire request and borrows the complete-command
carrier, validating the exact primary node/PG/epoch. It does not decode command
authority. The complete-command response cap includes framing and fits within
the outer frame including the six-byte success envelope.

Literal `direct_prepare_payload_v1_{request,reply}.hex` fixtures pin the DSNP/
descriptor-v1/SSE-S3-v5 composite. The 963-byte request SHA-256 is
`a18d3396ec7173d894f644ac09dd6a6da61efe5d59d4d7f86b0c92dea8c29e81`.
The 80-byte reply contains `opaque context`: this is framing evidence, not a
valid terminal command, cryptographic rewrap or durable receipt assertion.
Tests pin exact bytes, request/route correlation, profile and version-selection
rejection, truncation/trailing data, pre-allocation nested-length bounds, and
exact/one-over directional frame admission.

### Candidate Direct PUT terminal installation V1 — 2026-11-16

`storage_rpc/complete_direct_install.rs` adds DTIQ/DTIC V1 on distinct kind
**184**, frontend-only with Progress admission, as part of the pending RPC
**36 → 37** transition. Live dispatch remains unsupported. The candidate
receiver now validates the admitted request and retained preparation inside the
pending-slot transaction before returning confirmation; the framing types alone
confer no decoded-command authority. No encoding changes accompany that receiver.

DTIQ: magic4, u16 version, u32 preparation length, the exact DTPQ V1 preparation,
then the existing borrowed complete-command carrier (node u32, epoch u64, PG u32,
CRC64 u64, command length u32 and complete bytes). The two route subjects must
match. DTIC: magic4, u16 version and SHA-256 of the entire DTIQ request.
Its exact length is 38 bytes. All request fields, including the original cutoff,
are bound by that digest; errors do not establish noninstallation.

The cap is **8,405,753 bytes**, derived from ten framing bytes plus independent
maximum preparation and complete-command capacities. Tests admit the exact cap
and reject one byte above it at directional frame admission, preserve maximal
complete-command capacity, and reject truncation, trailing bytes, crossed routes,
unknown versions, oversized nested lengths and stream-installation carriers.

`complete_direct_install_tests.rs` composes independent literal DTIQ V1 framing
and a literal command carrier with the immutable
`direct_prepare_payload_v1_request.hex` specimen. The 1,015-byte composite
SHA-256 is `4a5e11e32c4cdae782a2670b1024aa3a6fb0a18f4ca1d9aa4b77d00082ee21c4`;
the exact DTIC bytes are independently pinned. The command is `opaque context`,
so this freezes the DTPQ1/DSNP1/descriptor1/state10/SSE-S3-5 framing combination,
not a valid terminal command. No historical fixture was replaced.

### Candidate acknowledgement request/reply V1 — 2026-11-14

Related new framing: candidate acknowledgement request/reply `SART`/`SAOK` V1
uses distinct kind **179**, frontend-only authentication and Progress admission.
Both live and candidate dispatch reject it as unsupported pending effect
integration. It extends the same uncommitted RPC **36 → 37** transition without
replacing predecessor evidence.

Acknowledgement request grammar: magic4, version u16, receiver-route V1 (58
bytes, naming the **object PG**), provenance tag u8 and the existing direct or
stream file provenance, receipt count u16, then ordered
`(shard_index u8, stored_size u64, crc64 u64)` entries. Count is 1..=32, indices
are contiguous from zero, and sizes are equal, nonzero and at most 16 MiB. This
is framing validation, not retained-window geometry or custody validation. No
physical keys or caller-selected data PG are encoded. The frame cap is
`6 + 58 + 1 + max(8 + 4 + 16384, 4 + SFPI_MAX) + 2 + 32 * 17`.
Reply: magic4, version u16, full-request SHA-256 (38 bytes). Receipt CRC64 zero
is valid. The receiver must independently confirm provenance before any future
acknowledgement-row SQL; framing alone cannot grant that authority.

Frozen complete RPC-v37 composites, request ID 17, kind 179, SART/SAOK-v1:

| Provenance | Request SHA-256 | Success-response SHA-256 |
| --- | --- | --- |
| Direct, descriptor-v1 | `dcb2f348c26c54a9665dbceb87af1926a7c1294a66f614a863305f939f8c4f55` | `c2e5f483f69aab2bf22dd1be45bf62c7384afba1982bbb237252b48605f628e7` |
| Stream, SFPI-v1/SALL-v1/descriptor-v1/state-v10/SSE-S3-v5 | `542c96463a99e2a319c8600e0cd2922c85f27b5f206edecb8e2ba1ef15ed9dd0` | `c2ecb9e5034a687aaf2a09fc51b7c51c5f272b418254716a21459d17d33f28f1` |

`storage_rpc/complete_staging_ack_tests.rs` freezes these specimens. Shared
provenance encoding leaves all existing SWRT/SWOK specimens below unchanged.

### Candidate physical file request/reply V1 — 2026-11-14

`storage_rpc/complete_staging_file.rs` defines `SWRT`/`SWOK` V1, selected only by
owner-test candidate servers, not live dispatch. The candidate owning Direct PUT,
streamed PUT and UploadPart senders use the same unchanged bytes; live publisher
selection remains gated.
This is a transport grammar, not confirmation or physical authority. Distinct message kind
`StagingShardWrite` (**178**) now selects it; live dispatch rejects that kind as
unsupported. It appends to the same pending RPC **36 → 37** transition; no current or
historical grammar/evidence is replaced and no storage schema changes.

Request: magic4, version u16, existing 58-byte receiver-route V1, provenance tag
u8, provenance fields, shard index u8, payload length u32 and payload bytes.
Tag 0 carries logical size u64 and length-prefixed descriptor (maximum 16 KiB).
Tag 1 carries length-prefixed `SFPI` V1 with its existing independent cap.
Shard payload is bounded to 16 MiB; whole-request cap is
`6 + 58 + 1 + max(8 + 4 + 16384, 4 + SFPI_MAX) + 1 + 4 + 16777216`.
These are framing bounds, not authorization of any window geometry. The stream
carrier retains its nested primary identity; the outer receiver may differ,
but PG/epoch/topology must agree and the outer cutoff cannot extend it.

Reply: magic4, version u16, complete-request SHA-256 bytes32, stored length u64,
CRC64 u64 (54 bytes). The sender validates the digest and both acknowledgement
fields against its encoded request; there is no repeated payload checksum pass
on reply validation. Any future incompatible change to the outer grammar advances
this V1. Independently versioned inner changes append new complete version-vector
evidence without rewriting the following vectors.

`complete_staging_file_tests.rs` freezes SHA-256 of the **complete binary RPC
frames**, including envelope and frame checksum (not hashes of hex files).
The initial kind-3 composites below remain frozen predecessor evidence, not a
dispatch contract: epoch 1414682451 in the legacy grammar starts with `SWRT`, so
payload-prefix dispatch is ambiguous and has been removed.

| Composite | Request SHA-256 | Success-reply SHA-256 |
| --- | --- | --- |
| RPC37/file1/descriptor1, Direct PUT | `0a6410576a21a31f838dcbdba4fc201c4a3e58369d20dca8ec6bad1577e49bc6` | `51f3d10f4dd94baca153527f02e3d9c75aec38830276447b5a3e03c5e7edc71c` |
| RPC37/file1/SFPI1/SALL1/descriptor1/state10/SSE-S3-5, stream | `84d37aa469eea7346ae42f7df3f641bc5e40fc89a3731b340b8e9ab59b6f3247` | `85df9f75f9d5ab0bead242886ae65d85ab8ff1f12106e02f66d96d735d4a5e89` |

Appended kind-178 complete-frame composites (same nested version vectors):

| Composite | Request SHA-256 | Success-reply SHA-256 |
| --- | --- | --- |
| RPC37/kind178/file1/descriptor1, Direct PUT | `95d937e81c31b6b81df270ad3cf90bcc347bdd27fd4f7f1b971c0e4e3420f275` | `4a95df34cc0c10cd91e4cc69d8df6ac800e6838153b8e7f38771bdffc1d73034` |
| RPC37/kind178/file1/SFPI1/SALL1/descriptor1/state10/SSE-S3-5, stream | `410ff6adeb5d86cda4a677460a9f424f040db3633c023db3a1f14a871727a1c9` | `17707320f70171bfea8490cd833b4bd473a44a2ba836b7272686cf562f7ab722` |

Installed receiver integration uses kind **178**, with the unchanged file V1
payloads and exact `MAX_REQUEST_BYTES` frame-admission cap. It is explicitly
frontend-only and uses `Progress` admission, matching the legacy write role without
widening another principal's authority. Kind **3** always uses the legacy decoder,
including on candidate servers. The raw test-send adapter is not a production
file-write API. Request-bound errors/successes traverse the existing authenticated
Unix/TLS envelope. All predecessor codec specimens remain unchanged.

### Candidate replica abandonment payload V1 — 2026-11-11

`storage_rpc/complete_replica_abandonment.rs` adds distinct `RABD`/`RAOK`
purposes. The request is magic4, version u16, conservative absolute wall cutoff
u64, primary node u32 and the unchanged complete-command frame. The response is
magic4, version u16, primary node u32, recipient node u32, epoch u64, PG u32,
log index u64 and complete-command SHA-256. The primary must differ from the
recipient. Maximum request size is `MAX_COMPLETE_COMMAND_BYTES + 46`; response
size is 66 bytes. ID 28 uses the larger replica cap while each payload decoder
keeps its own exact bound. This appends to the same uncommitted RPC **36 → 37**
transition. No primary-abandonment specimen or earlier format evidence changes.

Four literal composites (paths relative to `crates/storage/src`; hashes cover
complete fixture files) freeze this separate family:

| Specimen | SHA-256 |
| --- | --- |
| `pg_store/testdata/complete_replica_abandonment_payload_v1_command_v14_context_v1.hex` | `793e17074d3c9fe9b6eafd4a221067c7a9485b2ca91f16b92a82243040df4b75` |
| `pg_store/testdata/complete_replica_abandonment_confirmation_v1_command_v14_context_v1.hex` | `5e3f2a7be93c19a5ba9abf2539b7d4649882dd3d5f63c532c15dd5b7371c1740` |
| `storage_rpc/testdata/complete_replica_abandonment_rpc_v37_payload_v1_command_v14_context_v1_request.hex` | `7df77722b3178a7b914fa23c77b519ddcdb9b011b0a0da481d891d1c50c01532` |
| `storage_rpc/testdata/complete_replica_abandonment_rpc_v37_payload_v1_command_v14_context_v1_response.hex` | `8ec2b7b02982235acb3ea34b56cf6e02b67801e1b8a3cbddc8b9666baf2df523` |

Tests pin encoder bytes, frame CRC64, success envelope, every confirmation field,
purpose separation, version/length/trailing-data rejection and exact-cap/+1
admission. Framing is not primary confirmation or cleanup authority. Only owner
tests select the admitted replica receiver; live dispatch remains unchanged.

The subsequent owning sender consumes these unchanged V1 specimens. It retains
primary-confirmed custody, the exact primary section/session, immutable cutoffs
and per-recipient uncertainty while validating the request-bound confirmation.
There is no additional wire/schema advance or ordinary-path fsync in that slice.

## Pending Route Dependency Index V2 — 2026-11-06

The current PG schema advances **11 → 12** for a bounded tagged pending-route
index. Its record grammar has no independent version tag: the PG schema owns
its version, and the checksum domain advances to
`argmin.metadata.pending-route-dependencies.v2`.
Each dependency is 17 bytes: big-endian u64 epoch, u8 target tag, big-endian u64
target value. Tag 0 is the existing bucket-route hash; tag 1 is an exact PG ID
whose high 32 bits must be zero. Epochs must be positive and fit SQLite's signed
integer domain. Entries are strictly ordered by epoch, tag and value, without
duplicates; the count is 0..5 and the blob is at most 85 bytes. The SQL read
checks the blob size before copying it into Rust, including for corrupted rows.

The checksum binds the literal V2 domain, u64 command epoch/PG/index/checksum,
u8 count and all ordered dependency records. The literal zero/one/two/five-entry
specimens in `pending_route_index_tests.rs` pin CRC64 values
`3cadc84cf5adf472`, `5e5d0ae6504b20df`, `0e3d87b0c93ca8e3` and
`5ffa78601569518e` respectively. SQL reopen preserves both exact bytes and CRCs.
Exact PG dependencies are checked against the configured topology when resolved;
they are never reinterpreted as hashes. Both exact-route and oldest-epoch
inventory consume the bounded index without decoding the pending envelope.

Ordinary commands still project only their existing bucket reservation.
Command-bound owner-window components can project exact object/data/release
routes, but production commands do not yet carry those descriptors or install
their projections. No new custody path, owner creation or physical cleanup is
activated. Slot insertion/replacement keeps the index in its existing transaction,
and slot deletion still cascades it; there is no added transaction or fsync.

`schema_manifests/pg_schema_v12.catalogue` seals the changed route table and the
pending-window index below (SHA-256
`8c3c8588a6eaa5e57c106d776f95dcd62f7a14625de970cd1c74c03ca5d52ea9`).
The schema-11 catalogue and V1 checksum-input/result literals remain immutable;
a V1 table populated from the old catalogue is rejected at current schema
admission without changing its rows or version. There is no compatibility reader.
The placed/reclaim reference grammars remain unchanged. Pending indexes are not
materialized canonical/checkpoint state. These index changes leave canonical
state 10, checkpoint 8 and applied command 13 unchanged. The subsequent paging
integration below advances RPC 35 to 36 and appends its complete composites.

### Pending staging protection index V1 (same schema-12 advance)

`metadata_command_pending_staging_protection` is a singleton child of the
pending slot, with a required explicit empty record for ordinary commands.
It is written in the existing insertion/replacement transaction and cascades
on slot removal; it adds no transaction or fsync. A failed index write rolls
back the slot and its other indexes together. This table is runtime pending
coordination, not materialized canonical/checkpoint state.

A nonempty record can be constructed only from a command-bound introduction or
append projection. Its installer requires an open transaction, the exact pending
command bytes/identity/checksum, and the same canonical topology used to bind
the descriptor. A single bounded query reads its integrity-bound evidence
without decoding the envelope. Missing rows, oversized bytes, crossed identity,
wrong topology or malformed protection fail closed.

The PG schema owns this grammar (no independent version tag). An empty record
is zero bytes. A nonempty record consists of a 32-byte topology SHA-256,
32 ASCII bytes of attempt ID, u64 introduction epoch/index, u32 window index/data
PG, 16-byte physical hash, u64 VID/placement epoch, u8 EC k/m, u32 acknowledgement
primary and k+m u32 file participants in shard-index order. Integers are big-endian.
The fixed prefix is 126 bytes; the EC maximum of 32 bounds the record to 254.
The checksum domain is `argmin.metadata.pending-staging-protection.v1`, followed
by u64 command epoch/PG/index/CRC, u64 encoded length and the exact record bytes.
Topology uses SHA-256 over `pending-staging-protection-topology-v1` and the
canonical ascending u32 PG list, also big-endian.
`pending_staging_index_tests.rs` pins the literal empty, three-participant and
32-participant specimens with CRC64 values `0596286e908ff97a`,
`8490e8337c3bf695` and `256b7db29ce1cb93`, respectively, including exact SQL
reopen evidence. These expected values do not use the production checksum helper.

Current command fields remain unchanged and initialize only empty records.
The paging integration below consumes nonempty indexes, but mandatory descriptor
dispatch and accepted/uncertain frontend custody remain coordinated integration
work. No readable payload representation or physical cleanup authority is added.

Schema 12 is frozen by the 2026-11-08 pre-activation checkpoint. Both pending-index
changes belong to this single schema advance; the schema-11 predecessor remains
unchanged evidence.

### Pending-window scavenger cursor — RPC 36

RPC **35 → 36** adds `PendingStagingWindow` cursor tag 8. Its exact 69-byte
encoding is u8 tag, u64 command epoch, u32 object PG, u64 command log index,
u64 command CRC, u64 protection-index CRC and 32 bytes of topology SHA-256;
integers are little-endian, as in the enclosing RPC. It pairs only with the
existing tag-2 staging-protection reference. The receiver rejects invalid index
ranges, crossed PGs, future placement epochs, malformed participants and crossed
cursor/reference kinds. The Unix client also rejects incomplete pages that echo
the requested cursor without progress. The audit pass additionally enforces
native phase/key ordering across all responses, with bounded pending-slot
replacement restarts and rejection of retired pending identities. This
process-local progress validation does not change the cursor grammar.

The cursor identifies the exact pending slot/index, not a row offset into a
decoded command. Exact resume skips the already emitted window; slot replacement
or materialization restarts discovery from the beginning within the existing
read snapshot. Missing or corrupt indexes fail closed. Unused windows stay
outside readable/backfill discovery, while an append's selected segment remains
in the existing pending placed-reference index.

`pending_staging_scavenger_rpc_v36_{request,response}.hex` freeze the new cursor
with unsorted file participants and an independent acknowledgement primary.
The complete v35 materialized-window, bucket-reservation, shard-ack,
stream-creation, abandoned-log and checkpoint-transfer specimens remain unchanged
and are explicitly rejected. Corresponding v36 specimens are appended, including
both checkpoint-v7 rejection and checkpoint-v8 current request/response composites.
Authentication-v2 request/response bindings likewise append their v36 frame
composites and retain exact v35 bindings as rejection evidence; the authentication
grammar and fixed request-transcript digest do not change.
Nested canonical/checkpoint/command/encryption versions do not change. No
compatibility reader, extra write transaction or fsync is introduced.

## Owner/Window Foundation Checkpoint — 2026-11-06

This checkpoint records reviewed foundations, not activation or completion of
the coordinated cleanup-ownership protocol. Its schema, checkpoint, RPC and
abandoned-command formats are live; production commands do not yet create new
staging owners or switch frontend custody. This is the checkpoint's frozen format
vector; the 2026-11-08 checkpoint above supersedes its current-writer values. Later
incompatible changes require new versions and retained predecessor evidence, even
while integration remains incomplete.

| Format | Checkpoint version | Change |
| --- | --- | --- |
| PG schema | **11** | Five normalized owner/window/participant/reference/resource tables; replica-state digest version 10 |
| Canonical metadata state | **10** | Complete ordered inclusion of all five tables and columns in incremental/full state digests |
| Metadata checkpoint | **8** | Complete owner graph export; deterministic structural validation and destination-topology validation before replacement |
| Applied metadata command | **13**, unchanged | Owner introduction/terminal-transfer command integration remains pending |
| Storage RPC | **35** | Paged audit adds a staging-window cursor (tag 7) and exact-participant protection reference (tag 2); checkpoint/digest changes alone did not require an outer bump |
| Abandoned-command log record | **2** | Tombstones bind the original applied-command bytes with SHA-256 as well as CRC64 |
| Private staging descriptor / abandonment-source carrier | **1 / 1** | Frozen component encodings; not yet embedded in live command envelopes |

### Pending-index predecessor evidence

`pg_store/pending_index_format_tests.rs` freezes the **unchanged** pending-index
grammars present in PG schema 10 and still emitted by the schema-11 checkpoint
writer. These deliberately untagged SQLite encodings are owned by `pg_store`:

- Route-dependency checksum input: literal
  `argmin.metadata.pending-route-dependencies.v1`, then big-endian u64 command
  epoch, PG, log index and command CRC64; u8 dependency count; ordered pairs of
  u64 dependency epoch and bucket-route hash. Independent literal inputs cover
  zero, one and two entries, including hashes/checksums with the high bit set.
  Their literal CRC64 values are respectively `aa81fe2caff1fe8f`,
  `c6cfcd4370d840aa` and `a6a244c4dc1203bd`; both production computation and the
  raw SQL checksum column after reopen must equal these fixed values.
  The schema accepts two dependencies; current command projection emits at most
  one bucket reservation. At the foundation checkpoint, SQL restart/readback and
  corrupted-checksum rejection exercised the V1 production reader without
  decoding the command. With schema 12, the retained V1 inputs/CRCs and table
  rows instead pin non-mutating unsupported-schema rejection; V2 tests cover the
  current production reader.
- Placed-reference record: 54 bytes, comprising u32 data PG, 16-byte hash, u64
  generation, placement epoch, stored length and CRC64, then u8 `k` and `m`.
- Reclaim-protection record: 30 bytes, comprising u32 data PG, 16-byte hash, u64
  generation, then u8 `k` and `m`. It deliberately carries no readable-payload
  length, checksum or integrity witness.

The latter two literal records are compared with bytes written by real pending
slot installation and reopened from SQLite. Existing paging tests separately
cover bounded multi-page scans and transactional replacement. These new tests
do not alter any writer, version, schema or old fixture. They are format evidence,
not proof that pending commands already protect owner windows.

The containing durable format is the **PG schema**, whose catalogue freezes the
sidecar columns/page tables but not these blob/checksum grammars. Pending indexes
are derived from the exact pending command and are not materialized canonical
checkpoint state. An incompatible index change must advance the containing PG
schema, retain this evidence, and update slot installation/replacement/readers
together. This foundation checkpoint retains the evidence with the unchanged
index writer, establishing the parent-commit gate required by `versioning.md`
for the subsequent index-format change.
Changes to the command carrier or scavenger wire grammar additionally require
their own coordinated versions and composite evidence.

### Owner persistence at the checkpoint

`schema_manifests/pg_schema_v11.catalogue` pins the schema-initialization
catalogue, including CHECK/FK clauses and static triggers. Digest bootstrap
separately installs registry-derived triggers, exercised by the per-column
incremental/full-digest tests. The catalogue's file SHA-256 is
`3d310e97719df8dc5a0dfb8e4bc9b24ee714da20f7e45afc7dff54b08a57f25d`.
Schema 11 permits additional terminal UploadPart
release obligations: resource slots 0/1 retain creation/original finalization,
and contiguous slots 2.. retain independently authenticated abandoned proofs.
Additional slots are release-due only; central SQL/checkpoint validation rejects
gaps, duplicate stable identities and invalid lifecycle/subject/topology. This is
included in this checkpoint's single 10 → 11 transition, not a second bump in
one commit. Schema 11 is now frozen, not an editable candidate.
The schema-10 catalogue and checkpoint-7 bytes remain untouched and rejected;
canonical-state-v8/v9 aggregate evidence remains independent of the current
table inventory. No migration or old reader is introduced.

Immutable checkpoint-8/canonical-10/PG-11 fixtures are appended under
`pg_store/testdata/`: `checkpoint_v8_canonical_v10_pg_v11_sse_s3_v5.hex`
(9,639 decoded bytes) preserves the MPU/encryption representative with empty
owner tables; `checkpoint_v8_canonical_v10_pg_v11_staging.hex` (20,881 decoded
bytes) populates eight owners and every current target, lifecycle, destination,
generation-responsibility and bucket-resource role/state tag, but omitted the
required generation high-water. Those original bytes are retained unchanged as
correctly sealed **semantic rejection** evidence. The additional
`checkpoint_v8_canonical_v10_pg_v11_staging_generation_fence.hex` retains that
owner corpus with its durable object-generation counter and is the current
accepted representative (20,942 decoded bytes, SHA-256
`7f9b717357d7bed0aed5bd75a2ccad320279d1c0f4f84c704fe3ad18dae9ceb7`). Their decoded
bytes, SHA-256 values, state digests and checkpoint CRCs are pinned by tests, along
with literal coverage assertions. These are owner-local format specimens, not
proof that commands already create or transfer durable custody.

`checkpoint_v8_canonical_v10_pg_v11_abandoned_finalizations.hex` additionally pins
slots 2 and 3, independent proof epochs, and their retained original terminal
proof (11,658 decoded bytes, SHA-256
`6b706d4eeaa414e5040daecbde816e5507c292f092dff210271e4c7d244a8643`).
The original accepted and semantic-rejection specimens above remain unchanged.
SQL loading and checkpoint import reject noncontiguous slots, live additional
obligations, duplicate stable identities (even with changed lease evidence),
missing terminal custody and crossed release PGs before destination replacement.

Checkpoint scaling is outside this pending ownership-format change.
The uncommitted paging/export-session experiment has been withdrawn; no page
format or export-session RPC kinds are added. The existing 100,000-row
per-table decoder limit and 64 MiB whole-frame transport limit remain unresolved
in [Metadata checkpoint transfer](../plans/metadata-checkpoint-transfer-plan.md).
The cleanup-specific checkpoint validation, version advances and immutable
composites below are retained; they are not evidence of bounded large-PG
transfer or aggregate memory use.

The nested canonical-version advance appends proof/carrier, runtime-config,
runtime-map digest, control-plane state/command/RPC and storage transfer
composites without changing their outer versions. The preceding control-plane
state-v32, command-v20 and RPC-v18 canonical-v9 aggregates are now retained as
literal files, captured with the unchanged predecessor writer/version and
verified against their existing frozen hashes before adding the v10 vectors.
Their decoded SHA-256 values remain respectively
`f30c3ec49cb64e56ee46b1f69b8db14bc1130941f6ca92f735e76c35b95a049c`,
`ac76619b417cb557ef985243d804f989d1bc5bb982784a8701da609024dcfcc1`, and
`d6664e05b4b9be005dbb0dc85a3a38ab600fa7ae84daf23a6da9ec788567c6b5`.
Proof-bearing predecessor state/commands and standalone v9 proof carriers are
rejected. Proof-free outer messages remain current; outer grammar has not changed.

The initial storage-transfer evidence included four literal complete v34 frames under
`storage_rpc/testdata/`, tested by `checkpoint_transfer_format_tests.rs`:

| Composite (RPC / checkpoint / canonical / PG schema) | Carrier | Decoded frame bytes | Decoded SHA-256 |
| --- | --- | --- | --- |
| 34 / 7 / 9 / 10 | Base-install request | 7,884 | `3550759a9078a8cca55298ce0b8fc4107a2995317d30e6126140662ee38e926b` |
| 34 / 7 / 9 / 10 | Checkpoint-export success response | 7,874 | `95274953efc07179a54c330dd88d53b50fbe67849f88133804f00c22d3e6c3fa` |
| 34 / 8 / 10 / 11 | Base-install request | 9,707 | `bce17e0f1a2e0ffe99735df0fe0b60b7280053d0cf476d91b8bb33707686eb67` |
| 34 / 8 / 10 / 11 | Checkpoint-export success response | 9,697 | `72a7dbefe02d5dbe7040aea87d1e39fc59c4a1444c6f488b0790713af10a1c27` |

The following describes their original v34 validation. The paged-audit integration
below appends v35 counterparts and retains these v34 bytes as outer-version
rejection evidence; exact nested-v7 rejection is now exercised inside v35.

The filenames encode that complete vector and carrier. Both use the independently
frozen PG-1 MPU checkpoint specimens above, including SSE-S3-v5 state. The v7
composites preserve those original checkpoint bytes verbatim inside the unchanged
v34 routing/frame and success-envelope writers; they do not relabel a current
checkpoint or regenerate historical bytes during the test. Production decoding
must accept the outer frame and checksum (and the response success envelope),
then return exactly `UnsupportedMetadataCheckpointEncodingVersion { actual: 7 }`
for each carrier. The v8 counterparts decode to the expected request/response
and match the current production encoders byte-for-byte, including outer framing.
The checkpoint-bearing response is an export response, not the base-install
acknowledgement. These four frames pin those two carriers, not the entire RPC
catalogue. The separate empty-PG-11 transfer round-trip and its retained old
checkpoint tuple remain useful coverage but are not complete composite evidence.

Materialized owner/window/resource routes now participate in both exact history
enumeration and the epoch-floor summary. They use the existing
`MetadataCommandResource` reference kind (wire tag 4): object recovery, every
window's data-PG route, and each proof's historical bucket-PG release route remain
needed after pending commands, sessions and reservations disappear. The existing
route-reference grammar and format versions do not change. Expiry and lifecycle
do not prune these references; retirement remains separately gated.

The unpaged cleanup-reference scan also projects retained staging windows into
the existing identity-only protection alternative (wire tag 1). The Rust names
are now `ProtectionOnly` / `ShardScavengerProtectedShardSetReference`; the wire
fields and their non-readable meaning were unchanged, so that step kept RPC 34.
The immutable v22 reclaim-page payload is unchanged, and
`storage_rpc_v34_unpaged_protection_reference_bytes_are_unchanged` pins a literal
unpaged response. This projection is deliberately conservative and contains no
actual size, CRC or witness; it cannot authorize repair/backfill or deletion.
Exact historical participants stay in the owner graph. The paged audit cursor
and exact-participant integration were not covered by this reuse of the unpaged
response shape; the separate v35 integration below now supplies them.

Paged audit advances the frame grammar to **35**. Cursor tag 7 carries the
object PG, SHA-256 of the complete canonical PG topology (domain
`staging-protection-cursor-topology-v1`), attempt, introduction epoch/index and
window index. Reference tag 2 carries the identity-only shard set, original
placement epoch, ordered file nodes and independent acknowledgement primary.
The topology fingerprint is a resume-domain check, not authentication or cleanup
authority. Participant counts are EC-bounded and unique; crossed cursor/reference
alternatives fail decoding. These alternatives contain no readable geometry,
checksum or witness, and cannot authorize repair, backfill or deletion.

Literal `staging_scavenger_rpc_v35_{request,response}.hex` specimens pin the new
framed grammar. The stream-creation, bucket-reservation and shard-acknowledgement
corpora have separate v35 files, with every v34 specimen retained and rejected.
All four checkpoint-transfer composites are also appended at v35 (including
checkpoint-7 semantic-rejection specimens), preserving the original payloads.
Current tests compare complete encoder output to the new literals; historical
bytes are not regenerated or edited. Inline frame/encryption evidence is likewise
appended, as are authentication-v2 request/response composites containing v35
frames (with v34 composites retained and rejected). Existing payload-only tag-1
evidence remains unchanged.

Persistence tests cover actual checkpoint install/reopen, correctly resealed
malformed owner graphs, foreign destination topology, replacement rollback at
each table and every column's incremental/full digest participation. Retention
tests use validated owner-only SQL specimens, including empty windows and two
production runtime-config refreshes. Command transactions, pending-introduction
and scavenger/backfill references, live-manifest correspondence, frontend custody
and physical-write exclusion remain required by the coordinated plan; these
tables alone do not authorize cleanup or close that milestone.

### Staging command-field grammar (not yet in live envelopes)

The coordinated integration additionally defines V1 introduction/append
descriptors in `pg_store/payload_staging_descriptor.rs`. The magic is
`staging\0`, followed by little-endian u16 version 1 and kind 0 (introduction)
or 1 (append). The complete descriptor is bounded to 16 KiB as a secondary
framing/allocation limit, not permission for individual fields to reach that
size. Central resource validation requires reservation IDs and owner tokens to
be 1–256 UTF-8 bytes, fitting both the authoritative reservation's 256-character
SQL columns and release transport. Leading-NUL identities also fail the source
SQL nonzero-length requirement and are rejected. Canonical operation and exact target-key
binding independently constrain the other proof strings. These checks also
apply to captured owner records, SQL loads and checkpoint validation.

Each descriptor contains the original subject and one immutable window;
introduction also carries the creation-proof/release-route evidence. Lifecycle
and resource roles are derived
from the introduction target, not independent serialized choices. No monotonic
clock, remaining-duration lease or local allocation cursor is encoded.

Five complete literals under `pg_store/testdata/staging_descriptor_v1_*.hex`
pin Direct PUT / streamed PUT / UploadPart introductions (417 / 417 / 564 bytes)
and streamed PUT / UploadPart append windows (241 / 385 bytes). They are checked
against both encoding and decoding. Preserve these files when this field grammar
advances. These are not checksummed command envelopes, transport frames, or
authority certificates: decoded descriptors still require actual-store topology,
command correspondence and ordinary command acceptance/recovery validation.

No current writer embeds these values yet, so applied-command version 13 and the
live format vector above do not change in this step. Coordinated activation must
advance the command grammar, make the relevant field mandatory and covered by
the command checksum, preserve the predecessor corpus, append complete command
and RPC composites, and adjust enclosing bounds. The standalone descriptor tests
do not satisfy that enclosing-format gate.

### Required staging command context (not yet in live envelopes)

`pg_store/payload_staging_command_context.rs` owns a private **V1 context
field**. Its framing is little-endian u16 version 1 followed by one kind byte:
0 ordinary, 1 introduction, 2 append, 3 abandoned-part follow-up. Ordinary is
exactly `01 00 00`; the other kinds add a little-endian u32 byte length and the
complete existing descriptor or source carrier. There is no omitted-field
default. Introduction and append commands cannot select ordinary, and other
commands cannot carry extraneous descriptors or sources. `AbortStreamUpload`
has two explicitly distinct contexts: ordinary closure and source-bearing
abandonment. An exhaustive match on the command enum owns that classification.

The descriptor body limit remains 16 KiB; the source V2 body limit is 22 header
bytes plus the 2 MiB payload and three-byte ordinary context. Version/kind/length/bounds are checked before nested
decoding, which also validates command correspondence and configured topology.
The field adds three bytes for ordinary commands or seven framing bytes to a
nested value. It adds no independent checksum or authentication pass.

Frozen outer bytes are composed with the existing immutable V1 descriptors,
historical V1/command-V13 source and appended V2/command-V14/context-V1 source
literals in the owner-local codec tests. Literal headers pin version,
kind, length and order independently of production constants. Nested format
advances append new complete version-vector evidence; existing literals remain.

This field is **not embedded in the live V13 command grammar**. The owned decoded
input exposes only its command ID, not a raw envelope or complete candidate that
can be reconstructed as ordinary. Application construction is private to a child
of the context module and derives both command and handler from the complete
retained variant; there is no parallel raw-envelope application constructor.
Read-only pending retention requirements are also selected from that variant:
generic proof routes plus captured window/source dependencies. This projection
does not install a sidecar or authenticate context with the bare V13 checksum.
Field decoding remains an ingress seam and does not establish command acceptance,
custody or source abandonment.
Activation must authenticate the whole field, including the ordinary versus
abandonment tag, within the applied command, advance that enclosing grammar,
and enforce combined command/RPC size bounds. Separate field validation cannot
establish that bond. Current live format versions and custody are unchanged.

### Candidate Direct PUT introduction preparation framing

`storage_rpc/complete_direct_introduction.rs` defines a new candidate payload
grammar, now assigned distinct kind **185** (`StagingDirectIntroductionPrepare`)
within the pending RPC **36 → 37** change. It is frontend-only with Progress
admission; ordinary dispatch remains unsupported and only candidate-test servers
select preparation. V1 requests begin with literal `DINQ`
and little-endian u16 version 1, followed by the V1 settled-prefix route tuple,
bucket/key/attempt strings and exact bucket-write reservation proof. The request
contains no caller-selected generation, command timestamp or descriptor.

V1 replies begin with `DINR` and u16 version 1, followed by the request SHA-256,
complete-command SHA-256, u64 absolute cutoff and the bounded complete-command
observation frame. Only descriptive borrowed framing leaves the decoder; command
validation and owning installation are distinct boundaries. Source proof field
bounds, aggregate limits, route identity and non-extending cutoffs are checked.

`storage_rpc/testdata/direct_introduction_v1_request.hex` and
`direct_introduction_v1_reply.hex` are independent exact specimens. The reply's
opaque body freezes outer framing only, not a complete-command composite; the
receiver regression separately compares real complete-command bytes. The new
`direct_introduction_rpc_v37_payload_v1_command_v14_context_v1_{request,reply}.hex`
specimens append complete RPC37/DINQ-DINR1/command14/context1/descriptor1 evidence,
including the six-byte success envelope. They are 353 and 720 bytes and embed the
unchanged `direct` specimen from `staging_context_carrier_v14_context_v1.hex`.
Tests pin exact bytes and independently decode the literal frames and complete
command. They are metadata-only preparation evidence, not installation or
physical-authority evidence. Earlier specimens and live frame versions remain
unchanged. Further nested-version changes require new composites.

### Candidate abandoned-part preparation framing

`storage_rpc/complete_abandoned_part_prepare.rs` defines `APCQ`/`APCR` V1
read-only preparation framing. Candidate RPC kind **187** now selects it within
the pending **36 → 37** cutover; ordinary production dispatch remains unsupported.
The request carries a settled-prefix route tuple,
source index/CRC and bounded opaque complete-command bytes. The response binds
the entire request by SHA-256, carries a non-extending absolute cutoff, exact
route echo and replica prefix, and hashes the returned complete-command bytes.
It does not mint authority or semantically validate those command bodies.

`storage_rpc/testdata/abandoned_part_prepare_v1_request.hex` (87 bytes) and
`abandoned_part_prepare_v1_state_v10_reply.hex` (200 bytes) pin literal outer
grammar evidence, including log-hash V1 and canonical-state V10. The request's
decoded SHA-256 is
`b1040a31bd7885d66d520373ed1e66b2c75dfa9c64e574c7c2bb970c3b153309`.
The small opaque source/cleanup bodies deliberately do not claim valid command
composites. Receiver integration must append real complete-command version-vector
specimens and semantic rejection evidence. These literals remain immutable when
that evidence is added. Exact-cap tests cover both payloads; the receiver-exchange
slice below adds directional framed-admission coverage.

The receiver-capture slice appends
`abandoned_part_prepare_v1_command_v14_source_v2_state_v10_{request,response}.hex`
(1,690 and 2,246 bytes). These contain real complete finalizer and source-bearing
cleanup commands: APCQ/APCR1, command14/context1, source2 with its nested complete
command14/context1, and log-hash1/state10. Writer comparison and independent
literal decoding cover both complete contexts and the next-index relationship.
These metadata-only composites complement (and do not replace) the small outer
grammar specimens. They are not authenticated frame, socket, all-member custody
or installation evidence on their own.

### Candidate abandoned-part receiver exchange

Kinds **187** (`StagingAbandonedPartPrepare`) and **188**
(`StagingAbandonedPartInstall`) are frontend-only, Progress-admitted candidate
operations within the pending RPC **36 → 37** cutover. Normal dispatch rejects
both. Preparation parks the receiver's sole exact capture before replying;
installation requires that original held section's owner and cannot reconstruct
authority from the exchange bytes.

`complete_abandoned_part_install.rs` defines `APIQ`/`APIC` V1. Requests contain
bounded length-prefixed exact preparation and response bytes. Confirmation is
the fixed magic/version plus SHA-256 of the entire installation request. It
confirms only replacement of the primary pending slot and indexes, not replica
apply, proof release, or cleanup. Both kinds have exact-at-cap framed admission
and cap-plus-one rejection tests.

`complete_abandoned_part_install_tests.rs` appends immutable evidence by composing
literal installation/frame headers and confirmations with the existing immutable
payload specimens. The small installation is 301 bytes; its confirmation digest
is `5a1666b96fbe72431f5171f93fa63179ec750c9666ea5465397514f960f3882f`.
The complete installation is 3,950 bytes; its digest is
`6e4f9870c588ddce2467c5dacfa5b5dbaec2a8fc03b40dda76e4260eaea21690`.
All four RPC37 request/response composites independently pin frame CRC64, success
envelopes and the nested APCQ/APCR1/command14/context1/source2/log-hash1/state10
vector. Existing framing and payload fixtures remain unchanged. Authenticated
Unix/TLS receiver tests exercise the actual exchange and transaction. The owning
frontend sender and live selection were separate gates at that receiver step.
The subsequent owning remote preparation/installation sender reuses these exact
specimens without changing the grammar or version vector. Its complete-pair
publication/terminal integration and live selection remain gated.

### Candidate Direct PUT introduction installation framing

`storage_rpc/complete_direct_introduction_install.rs` adds kind **186**
(`StagingDirectIntroductionInstall`) within the same pending RPC **36 → 37**
change. It is frontend-only with Progress admission and candidate-test-only
receiver dispatch. V1 requests are `DIIQ`, little-endian u16 version 1, a u32
length and exact DINQ1 preparation request, then a u32 length and exact DINR1
preparation response. Each component and the aggregate have separate caps;
decoding borrows the embedded bytes. V1 confirmations are `DIIC`, u16 version 1
and SHA-256 of the entire continuation request, exactly 38 bytes. These bytes
describe an exchange; only the original receiver section's parked holder can
authorize installation. A valid request cannot recreate that holder on reconnect.

The frozen outer composite in `complete_direct_introduction_install_tests.rs`
uses literal headers and the unchanged `direct_introduction_v1_{request,reply}`
specimens: 361 bytes, confirmation digest
`55ec8efe91528a7b61631116ae0a03fdd2bfc6cf7c3722fd25eb04b6d6789265`.
The complete-command composite in
`payload_staging_direct_introduction_install_rpc_tests.rs` uses literal headers
and the existing RPC37/DINQ-DINR1/command14/context1/descriptor1 specimens:
977 bytes, confirmation digest
`7cd4962755ee7e8cb834eef48fa86250d3be72ab8d6490fb7e71c1ff037430a7`.
Both append evidence without regenerating predecessor bytes; nested changes
require new composites. No schema, command or context grammar changes here.

### Staging abandonment-source carrier (not yet in live envelopes)

`pg_store/payload_staging_abandonment_source.rs` owns an independent V2 carrier
for the exact failed `CommitStreamPart` command. Its layout is eight literal
bytes `stg-abnd`, little-endian u16 version 2, u64 complete command CRC64, u32
canonical-command length, and those complete V14/ordinary-context-V1 bytes. The source retains
its independently versioned applied-command grammar; it is not reconstructed
from only a session ID, proof or selected segment list. Other command kinds,
abandonment tombstones, unsupported carrier/nested versions, trailing bytes,
bad lengths and checksum mismatches fail decoding.

The complete carrier bound is **22 + 2 MiB + 3 bytes**, not 2 MiB including its
header/context. The payload keeps its existing 2 MiB capacity; enclosing RPC
admission must account for the added overhead at the coordinated live switch.
Framing and the declared nested length are checked before command decoding.
`testdata/staging_abandonment_source_v1_command_v13.hex` retains the historical
V1/command-V13/SSE-S3-V5 composite unchanged as exact rejection evidence. The V2
source and complete cleanup composites above append current candidate evidence;
the outer context V1 and applied command V14 grammars did not change when their
independently versioned nested source advanced. Future nested advances likewise
append new complete version vectors rather than revising existing evidence.

This value is descriptive evidence, **not an abandonment certificate or cleanup
authority**. Applying it requires the exact durable source tombstone/terminal
chain, actual owner/topology, follow-up identity/order, and caller-owned
transaction. Those checks are repeated at application, including after reopen,
compaction and epoch advancement. The carrier itself is not persisted or sent
by current production command dispatch. Coordinated activation still must make
it a mandatory checksum-covered field for the applicable follow-up, include
both source and cleanup overhead in enclosing bounds, retain pending source
custody until transfer, and append the complete command/RPC composites. It adds
no successful-write transaction or fsync by itself.

The exact-source binding requires **abandoned-command record V2**: it appends
the 32-byte SHA-256 of the original applied-command bytes after the original
CRC64. V1's `(ID, CRC64)` record was insufficient, including when hashed into a
compacted receipt. Current receipt SHA-256 covers the complete V2 tombstone;
retained-row and pending-slot comparisons reconstruct that same record from the
candidate's complete bytes. Peering's retained-log response carries both source
CRC64 and SHA-256 and compares both. This raw response-field addition is included
in this checkpoint's RPC **34 → 35** advance, not an additional version bump.
The applied-command grammar stays V13 and the source carrier stays V1. No SQL
column, materialized-state digest grammar, checkpoint grammar, or hash-chain
algorithm changes for this correction: command-log bytes are self-versioned,
and tombstones still do not mutate materialized state.

`storage_rpc/testdata/abandoned_log_range_rpc_v{34,35}.hex` pins complete
retained-log response frames without/with the source digest. The current encoder
matches the V35 literal; V34 fails frame admission, and every truncated digest
fails current payload decoding. The existing all-applied entry-range size bound
still dominates the fixed-size abandoned entries.

The parent commit's exact V1 tombstone literal is retained as rejection evidence,
with a new complete V2 literal and a V2/applied-V13/SSE-S3-V5 composite in
`testdata/staging_abandonment_tombstone_v2_command_v13.hex`. Its source digest was
independently computed with `sha256sum`. Owner tests deliberately compensate an
ETag to keep CRC64 unchanged while independently crossing reservation ID or owner
token, then prove rejection without custody mutation before/after reopen and
compaction. The original source still converges. Correctly resealed V1 records
fail before recovery effects; no legacy reader or CRC-only match remains.

## Consolidated Owner/Window Predecessor Evidence Audit — 2026-11-04

For the five formats below, this records the audited predecessor baseline. Older
version numbers in the historical evidence descriptions and baseline inventory
rows below are not the current writer values. The foundation checkpoint above
advances the stated subset; this audit itself changed no writer.

| Format | Predecessor version and owning source | Existing immutable evidence |
| --- | --- | --- |
| PG schema | 10, `pg_store/schema.rs` | `schema_manifests/pg_schema_v10.catalogue`, compared with the complete live SQLite catalogue |
| Applied metadata command | 13, `metadata_command.rs` | Original 30-case v13/SSE-S3-v5 object corpus; cleanup, terminal-transfer and shared-record supplements; existing bucket/registry encoding goldens |
| Canonical metadata state | 9, `control_plane.rs` / `pg_store/command_log.rs` | Fixed row/table/state digest vectors and canonical-v9/checkpoint-v7/PG-v10 composite |
| Metadata checkpoint | 7, `pg_store.rs` / `pg_store/command_log.rs` | `testdata/checkpoint_v7_canonical_v9_pg_v10_sse_s3_v5.hex`, including the complete table/column inventory and one populated MPU row |
| Storage RPC | 34, `storage_rpc/limits.rs` | Current frame/composite goldens; 37 stream-creation frames; unchanged two-arm reservation-builder and eight-case append-builder payload goldens; reservation and acknowledgement lifecycle corpora |

The command audit follows the existing reserve/create/append and terminal
encoders through their shared object, upload, part and segment records. It found
missing present object/part-segment integrity witnesses, per-part checksums and
initiated delete-marker identity, plus missing object/upload optional metadata,
retention and noncurrent branches. The new
`metadata_command_v13_owner_record_branches.hex` freezes **28** single-field
variations from the unchanged writer: **60,898** file bytes, SHA-256
`b37f01904ef435998cc4d1669075e43ff74fb410fba87ef844b38e299b460ba2`.

An executable inventory over the original corpus and all three supplements
requires both arms of **22 distinct optional fields**: put/live tags, metadata,
system metadata and retention; live noncurrent timestamp; upload tags, checksum,
initiated identity and retention; all three segment-record integrity fields;
both part-record checksum fields; previous-part metadata; creation cleanup
deadline; abort proof; and proof target context. It also requires all three
initiated-identity alternatives, both retention modes and all three legal-hold
states in each object/upload record family. Command-level stale-payload and
cleanup-list alternatives remain pinned by the original and terminal corpora.
This inventories shared record fields, not every occurrence or Cartesian
combination. Independently versioned encryption/checksum/integrity leaf grammars
retain their existing owner-local evidence.

The new tests require exact case-set equality, CRCs, writer-byte equality,
independent literal decoding, every truncation, trailing-byte rejection,
full/header noncurrent-version rejection, and unknown optional/identity/hold tags
through both readers. Separate literal assertions pin checksum payloads and
selected-versus-displaced roles, initiated marker identity and noncurrent time.
The inherited part-2/part-3 mismatch remains explicitly rejected by the subject
predicate: these are codec specimens, not valid apply/publication fixtures.

No further missing predecessor bytes were identified within this stated
first-slice encoder/record inventory. This is not an exhaustive audit of all S3
metadata, all RPC payload families or populated checkpoint rows. Compare the
actual implementation diff with the inventory before bumping: newly affected
writers outside it must still satisfy the parent-evidence rule. Existing files
remain immutable. Opaque command/checkpoint carriers and authentication v2 keep
their own grammar versions unless their fields change; append new containment
vectors when the independently versioned inner representation advances.

## Terminal Transfer Encoding Evidence Before Owner/Window Integration — 2026-11-03

`metadata_command_v13_terminal_transfers.hex` supplements the existing current
command corpora with twenty complete terminal-command specimens captured from
the unchanged v13 writer. Its 49,872 file bytes have SHA-256
`e0cdca8b99cc82317a976098e3ec45c3eab5ed5887d6e2d1568982b192969c5a`.
No production encoding, reader, command version or mutation behavior changes.

Six PUT cases cross Direct PUT versus stream-owned generation classification
with absent, standard and multipart stale payload. Twelve completion cases
cross absent/present omitted-part cleanup, absent/present active-session cleanup
and all three stale-payload forms, retaining the selected payload in every case.
Two part cases pin absent/present previous-part metadata and displaced segments.
The original v13 corpus had only stale-bearing PUTs, completion with all cleanup
lists populated and a previous-part-bearing part commit. The new literals pin
those additional field branches before owner/reference transitions change.

Tests require exact named-case coverage, current-writer byte equality, independent
literal decoding, CRC integrity, all truncations, trailing-data rejection and
older/newer rejection through full and header readers. Literal field assertions
separate selected payload, cleanup lists, generation ownership and release-route
classification. This is codec evidence, not authorized publication or cleanup:
in particular the part specimens inherit the original corpus's part-2 record
and part-3 segment, and the subject predicate must reject both. No successful
apply/recovery or physical safety is claimed. This scoped supplement is not an
exhaustive all-command/optional-field audit. Existing fixtures remain immutable;
a future incompatible advancement retains these bytes as rejection evidence.

## Cleanup Command Branch Evidence Before Owner/Window Integration — 2026-11-03

`metadata_command_v13_cleanup_branches.hex` supplements, without modifying, the
existing 30-command v13/SSE-S3-v5 object corpus. Its 13 complete literal command
specimens are 9,252 file bytes, SHA-256
`afe02f70bd6f05dd6089d800ef2f3c44d9fe238de1e291256d01bed38c4eb75e`.
They were captured from the unchanged v13 production writer before owner/window
fields are introduced. No format version or production mutation changes here.

The abort matrix covers absent proof, proof without target context and exact-key
proof, crossed with empty manifests and two-segment manifests with/without shard
integrity. The append matrix crosses PUT/UploadPart targets with absent/present
shard integrity. The original object corpus lacked proof-present abort and
UploadPart append specimens; its dynamic disposition test did not freeze those
bytes independently of the current encoder. This supplement is scoped branch
evidence, not an exhaustive corpus for all metadata command variants.

Tests compare the unchanged writer and literal decoding against all named cases,
require exact case-set equality and reject duplicate fixture names, truncation,
trailing data, invalid proof option tags and noncurrent versions through the
appropriate full/header readers. Decoded proof evidence also pins release
classification and historical-route responsibility. Bucket-wide proof examples
pin accepted codec grammar only; they do not authorize stream creation or
physical effects. Keep this evidence immutable and rejection-only after an
incompatible command advancement; it does not permit a compatibility reader.

## Bucket Reservation Lifecycle Evidence Before Introduction Custody — 2026-11-01

`storage_rpc/testdata/bucket_reservation_rpc_v34.hex` freezes **91** complete
frames from the unchanged v34 writer. Its SHA-256 is
`849fa9b36ff6f746c6caff0dea07258a01441538e21339a8e0e97ce3de6a9d34`.
The targeted family is acquisition (38), validation (39), heartbeat (123),
record release (40), retained proof release (11), stream-proof update (84) and
reservation listing (83). This is not an exhaustive corpus of all RPCs that
embed a reservation proof or of every error code.

The matrix pins optional target context, optional delegated effect authority,
the distinct optional release-operation deadline, original proof epoch versus
current route epoch, original versus renewed lease deadlines, every acquisition
outcome, empty/single/multiple-record lists, representative errors, and both
connection dispositions. Stream updates use exact-key stream-create proofs;
bucket-wide records separately exercise the absent-target representation.
Writer comparison and independent literal decoding are supplemented by
truncation/trailing-data, unknown optional/outcome tag, impossible list-count,
resealed noncurrent frame and bounded request-admission tests.

The frozen per-kind caps in the same order are 2,566, 2,572, 2,597, 2,572,
2,581, 6,276 and 83 bytes. Maximum-field valid **wire** requests fit them;
acquisition's existing cap allows one unused byte. This records protocol
admission, not a claim that every maximum wire string is a valid SQL value or
an authorized operation. No cap or production codec changes in this slice.

The proposed immutable introduction cutoff and discovery/custody binding are
not present in these records. Adding them must advance the affected containing
formats and append new evidence while retaining this corpus unchanged. Keep
release-operation deadlines, renewable reservation leases, introduction
acceptance cutoffs and physical-window horizons semantically distinct.

## Shard Acknowledgement Deadline Delegation — 2026-11-01

Storage RPC advances **33 → 34**. `ShardAckRecord` (12) now prefixes the batch
with an optional delegated effect deadline: one option tag, then two u64 values
when present (authority wall deadline and conservative portable wall cutoff).
There is no serialized monotonic instant or remaining duration. The receiver
binds the cutoff to its own monotonic clock and intersects it with its captured
route fence. `ShardAckValidate` (13) retains its payload grammar unchanged.
Record's maximum request grows from 184,340 to **184,357 bytes**; validation
keeps the original cap. No PG schema, command, canonical-state, checkpoint or
authentication-binding grammar advances.

The append-only 18-frame `shard_ack_rpc_v34.hex` corpus covers bounded/unbounded
record requests, unchanged validation requests and both response dispositions.
Its file SHA-256 is
`02840b756475ecd4b8b75d9d1ba6c6cf3ab3fb59fadce5f0b4de4851a170760e`.
The original 16-frame v33 corpus below remains byte-for-byte unchanged and is
rejected through both frame decoders. The 37-case
`stream_creation_rpc_v34_command_v13_sse_s3_v5.hex` composite has file SHA-256
`0e442b668f5709c98a9ed617b219731f36d75acbedcbb35e828c2b22e010a54a`;
its v33 predecessor also remains explicit rejection evidence. Generic frame,
SSE/checksum composite and authentication-v2 request/response specimens append
v34 evidence without replacing their v33 bytes. Unchanged payload-only goldens
remain unchanged.

## Stream Allocation Issuer Version Vector — 2026-11-01

Stream creation now persists the allocating node and its 128-bit process-local PG
lifetime in the existing atomic generation/session transaction. This is durable
provenance, not a persisted live lease: a restored replica stores the original
issuer, and only fresh allocation compares it with its own live lifetime.

The coordinated current vector is PG schema **10**, metadata command **13**,
canonical state **9**, checkpoint **7**, and storage RPC **33**. The RPC version
also covers the untagged expected-creation-command field; its maximum payload
grows by the fixed **20-byte** issuer. Control-plane state **32**, command **20**,
RPC **18**, runtime configuration **5**, runtime-map digest **3**, and storage
authentication binding **2** retain their grammar versions. Their independently
tagged nested state/command/frame evidence advances append-only.

New literal evidence includes `pg_schema_v10.catalogue`, the 30-case
`metadata_command_v13_sse_s3_v5_object_corpus.hex`, the 37-case
`stream_creation_rpc_v33_command_v13_sse_s3_v5.hex`, and
`checkpoint_v7_canonical_v9_pg_v10_sse_s3_v5.hex`. The checkpoint is 7,816 bytes,
SHA-256 `1f2919070ede532a206d699f715e14ba82ebef694ba2389369bb1ca70738ea32`.
All previous specimens remain; retired command, frame, checkpoint and nested
proof versions are rejected, not migrated.

Previously aggregate-only state-v32/state-v8, RPC-v18/state-v8 and
command-v20/state-v8 evidence is additionally frozen as literal aggregate files
captured from commit `b445ca14`, with the original hashes unchanged. The previous
derived checkpoint-v2/state-v8/schema-v9 specimen is likewise frozen independently
of today's table registry. Current aggregate hashes are:

- state-v32/state-v9: `f30c3ec49cb64e56ee46b1f69b8db14bc1130941f6ca92f735e76c35b95a049c`;
- RPC-v18/state-v9: `d6664e05b4b9be005dbb0dc85a3a38ab600fa7ae84daf23a6da9ec788567c6b5`;
- command-v20/state-v9: `ac76619b417cb557ef985243d804f989d1bc5bb982784a8701da609024dcfcc1`.

The historical evidence sections below describe their named vectors, not an
instruction to regenerate those vectors from current structs.

## Shard Acknowledgement Evidence Before Deadline Delegation — 2026-11-01

`storage_rpc/testdata/shard_ack_rpc_v33.hex` freezes 16 complete acknowledgement
batch frames from the unchanged production codec at `e5707f0b`. Its file SHA-256
is `2c1f50dfd6bc56f6ed05604ef7e3a997dcd3c41afaeaf0e200d875659a70cb05`.
Both `ShardAckRecord` (12) and `ShardAckValidate` (13) use the same untagged
route/count/key/acknowledgement payload, owned by storage RPC v33. The corpus
pins single- and two-item requests, empty success, representative expiry and
integrity errors, and both response connection dispositions. Error specimens
pin the shared envelope grammar, not an exhaustive operation-specific error
set or every RPC message kind.

Owner-local tests compare current writer output with the independent literals,
decode those literals directly and through bounded request admission, reject
truncation/trailing data and invalid counts, and reject correctly checksummed
v32/v34 frames. Both kinds admit the exact 4,096-item / 184,340-byte request cap
and reject one additional byte. This is evidence-only: no schema, frame,
authentication or durable-state version advances here.

Adding delegated effect authority changes the untagged registration request and
therefore requires a subsequent storage-RPC version advance. Keep these v33
specimens unchanged as rejection evidence, append new request/response and
authentication composites, and adjust the mutation request's cap for its full
portable deadline representation. Do not add a deadline to validation merely
because it currently shares the registration codec.

## Baseline Rules

The completed ownership inventory established one explicit current baseline version for each format.

Rules:

- Current-version constants should be named and local to the format owner.
- Parser/open paths should reject missing or unsupported versions with typed errors.
- Current-format construction should always write the current version.
- Version constants, wire tags, magic values, and codecs should not be public merely to let a
  non-owning crate assemble transport or test fixtures.
- Unsupported versions must be rejected inside the owner before logical dispatch or state
  mutation.
- If a format is self-describing by magic plus version, malformed/unknown magic and unknown
  version should have separate tests.
- If a format is SQLite-backed, use a dedicated metadata table or `PRAGMA user_version`
  consistently; do not infer schema version from incidental table/column presence alone.
- Every versioned durable, wire, transport, configuration, digest, and database format must have
  frozen, complete owner-local representation evidence. A leaf format or independently versioned
  outer grammar has an immutable manifest keyed by its own version. A composite containing
  independently versioned nested payloads additionally has append-only fixtures keyed by the
  complete relevant version vector. An incompatible grammar change requires a new owning version;
  an inner-only advancement with unchanged outer grammar appends a new composite-vector fixture
  without rewriting the old fixture or advancing the outer version.
- A SQLite schema version applies that general rule to the complete physical schema. Adding,
  removing, or changing any table, column, constraint, index, foreign key, view, or trigger requires
  a new schema version and a new manifest.

This ledger does not implement upgrade steps. It only creates a clean baseline that a
later upgrade framework can reason about.

## Current Format And Evidence Ledger

The ledger is maintained through an owner-by-owner evidence audit, not through speculative format
changes. A row is `recorded` only when the ledger identifies the private current marker, the current writer, the
owner-side rejection point, and permanent tests for all applicable cases:

1. the current writer always emits the current marker;
2. missing, too-old, and too-new versions fail before dispatch, mutation, or publication;
3. malformed magic and unsupported version are separate failures for magic-plus-version formats;
4. exact current bytes or equivalent sealed evidence pin the marker location and byte order,
   separating immutable outer grammar from composites containing independently versioned payloads;
5. authenticated or checksummed formats have resealed unsupported-version fixtures, so a checksum
   failure cannot accidentally stand in for version rejection; and
6. a nested representation either carries its own private marker or has an explicit rule binding
   every incompatible change to advancement of all containing formats.

The evidence in item 4 is append-only and version-indexed, not merely an exact fixture for whatever
the current writer happens to emit today. A format containing an independently self-describing
nested payload has two evidence layers:

- immutable outer-grammar evidence keyed only by the outer version, covering the outer marker,
  fields, ordering, widths, discriminants, and framing while treating nested bytes as an opaque
  field; and
- immutable composite fixtures keyed by the complete relevant version vector, for example
  `(replicated_snapshot_v1, control_plane_state_v32)`. Advancing only the inner version appends a
  new vector entry and retains the previous entry; it does not alter the outer-v1 grammar evidence.

If an inner change alters its containing field's width, ordering, optionality, framing, or other
outer grammar, the outer version advances as required by the dependency ledger. The representation
appropriate to each format family is:

- self-describing binary formats: the complete header, field order and widths, discriminants,
  optionality, and a mechanically exhaustive all-variant/all-branch exact-byte corpus;
- RPC and transport formats: the complete message-kind registry plus exact payload and outer-frame
  fixtures, including authenticated or checksummed unsupported-version fixtures;
- canonical text/configuration formats: the complete key/grammar manifest and exact canonical
  output fixtures;
- digest, hash-chain, and cryptographic binding formats: frozen domain separators, tag and field
  order, input encodings, and exact vectors;
- SQLite formats: the complete canonical physical catalogue described below; and
- unversioned nested representations: an explicit dependency ledger naming every containing
  version that must advance, with sealed evidence in every direct container.

Historical evidence remains even while its reader is unsupported. Retaining a manifest, exact
fixture, or rejection vector does not authorize a compatibility decoder. Existing `Recorded`
statuses must be re-audited against this append-only rule; a mutable current-only fixture does not
satisfy it.

Corpus completeness must be enforced rather than asserted by convention. Where a representation
has variants, message kinds, request/success/error shapes, or optional branches:

1. Compare fixture case identities against the authoritative production registry; do not maintain
   a disconnected test-only list that can omit a new production kind.
2. Construct cases through compiler-exhaustive matches over production enums, without wildcard or
   catch-all arms. Adding a variant must cause compilation failure until its evidence is supplied.
3. Construct framed structs without update syntax or defaults that can silently fill a new field,
   and explicitly cover present and absent forms of every optional field.
4. Require exact set equality between the production registry and fixture coverage for request,
   success, error, and optional payload families as applicable. Duplicate cases and unknown fixture
   identities fail as well as missing cases.
5. Where Rust's type system cannot enumerate a structural branch, expose a private owner registry
   from the production codec and compare it with the sealed corpus. A source-code grep is not
   sufficient completeness evidence.

`Evidence required` means a marker exists in current code but the complete evidence above has not
yet been consolidated in this matrix. `Design required` means the representation has no
self-describing marker and its outer-version binding must be made explicit before deciding whether
to add an inner frame. Neither status permits adding a fallback reader.

| Boundary family | Owner | Current candidate baseline | Gate status |
| --- | --- | --- | --- |
| PG SQLite schema and physical layout | `storage` | `PRAGMA user_version = 16`; version zero requires no user schema objects | Recorded: immutable catalogues retain versions 1–16. Schema 16 adds the exact prune-command digest to the Peering removal singleton. Schema 15 is rejected before storage opens. This node-local evidence is excluded from materialized checkpoint state. |
| Applied metadata-command envelope | `storage` | magic `argmin-metadata-command`; command encoding 13 | Recorded: v13 adds the stream allocation issuer to the exact generation/session creation command. All current variants have stable checksum evidence; the 30 literal v12/SSE-S3-v5 object specimens remain rejection-only beside earlier corpora. Header/full decoders reject noncurrent outer and nested versions before effects. |
| Abandoned metadata-command record | `storage` | magic `argmin-metadata-command-abandoned`; abandoned-command encoding 2 | Recorded: V2 binds original-command SHA-256 as well as CRC64; exact V1 bytes remain rejection evidence. Current literal/composite, framing/version failures, CRC-collision rejection and resealed persisted old/new-version rejection precede recovery effects. |
| Metadata-command log hash chain | `storage` | private `ARGMIN-METADATA-COMMAND-LOG-V1` hash domain and opaque fixed-width `MetadataCommandLogHash` carrier version 1 | Recorded for the coordinated carrier slice: PG hash columns remain schema-bound and every exported proof carries the independent version and value; broader command-log-format evidence remains a separate row below |
| Metadata checkpoint payload | `storage` | private `ARGMCPKT` plus big-endian `u16` checkpoint encoding 8 | Recorded: v8 carries the owner/window/resource materialized tables and canonical-state v10. Exact v8 composites are appended beside immutable v7 and earlier evidence; noncurrent nested checkpoints are rejected. Schema-13 pending sidecars are not checkpoint materialized state and do not advance this format. |
| Canonical metadata state digest | `storage` | private domain `argmin.metadata.pg-state`; opaque `CanonicalStateDigest` carrier version 10 | Recorded: v10 includes owner/window/resource state. All earlier proof-carrier composites remain immutable; current independently versioned outer carriers append v10 evidence. The schema-13 pending-sidecar digest is outside materialized state and does not advance this carrier. |
| Storage-node persisted runtime configuration | `storage` | canonical text beginning `argmin-storage-node-runtime-config-v6`; exact recovery reports include SHA-256 | Recorded: v5 text remains rejection evidence; current v6 appends the mandatory report digest. Exact text, complete proof carriers, restart and publication are tested. |
| Storage-node RPC frame | `storage` | magic `argmin-storage-rpc-frame`; frame encoding 38 | Recorded: V38 recognizes capped finalizer kinds 214/215 without production mutation admission; the V37 frame corpus and complete signed finalizer records remain exact rejection evidence. V37 introduced retained-log validation-budget error 28 without changing resource exhaustion 11. |
| Storage-node RPC authentication binding | `storage` | magic `ARGSRPCB`; binding encoding 2 | Recorded: exact request/response bytes cover absent and present transcript tags, a fixed production-derived transcript digest seals its domain/length/input grammar, typed framing/version failures are distinct owner-locally, and authenticator-valid versions 0/3 are rejected before server dispatch or mutation |
| Storage-node RPC authenticated transport frame | `storage` | magic `ARGSRPCA`; transport encoding 1 | Recorded: exact v1 bytes, owner-typed framing/version failures, allocation-ordering evidence, and valid signed inner envelopes in server-facing versions 0/2 fixtures prove rejection before authentication, dispatch, or mutation |
| Control-plane logical state | `storage` | canonical text with leading `version=36` | Recorded: V36 adds CPTL V1 terminal receipts and PG floors. V35 and earlier remain immutable rejection evidence. |
| Control-plane command envelope | `storage` | magic `ARGCPCMD`; command encoding 24 | Recorded: V24 adds retirement tag 20. V23 and older bytes remain rejection evidence, including nested journal/Raft composites. |
| Control-plane replicated snapshot envelope | `storage` | magic `ARGCPSNP`; snapshot encoding 1 containing logical state 36 | Recorded: state-v36 composites appended beside immutable predecessor specimens. Noncurrent inner state is rejected before installation. |
| Control-plane RPC frame and payloads | `storage` | magic `argmin-control-plane-rpc`; frame/payload encoding 19 | Recorded: exact 14,349-byte request/success/error catalogue includes heartbeat, recovery listing, runtime-map and pending-command error digests. V18 and all older aggregates remain immutable rejection evidence. |
| Authenticated control-plane RPC payload binding | `storage` | untagged big-endian RPC kind plus logical payload, bound to RPC encoding 19 | Recorded: authentication-envelope-v1 composites for RPC-v14 through v18 remain immutable; new v19 request/response fingerprints are appended. |
| Shared control-plane authentication envelope | `storage` | magic `ARGCPAUT`; authentication-envelope encoding 2 | Recorded: exact V2 signed catalogue (including finalizer service tag 7), immutable signed V1 evidence, and correctly re-signed versions 0, 1, and 3 rejected before dispatch or mutation by control-plane RPC, Raft peer RPC, and storage-node RPC |
| Single-authority control-plane journal hash chain | `storage` | untagged CRC64 seed and transition algorithms, bound to journal-record encoding 2 | Recorded: fixed canonical-state-v32 seed, one-step and multi-step v20-command transition vectors, and exact journal-record-v2 bytes seal the current algorithm, byte order, command contribution, and containing version. Complete v28/v15, v29/v16, v30/v17, and v31/v19 seed, transition, and record bytes remain immutable rejection evidence. |
| Shared durable-journal header and frame stream | `storage` | configured magic/version plus big-endian base offset, CRC64, and length/complement frames; bound to single-authority journal file 2, Raft WAL file 2, and Raft restart artifact 6 for logical-offset semantics | Recorded: the production shared reader has typed header failures, exact owner-specific full-file fixtures seal both v2 instantiations and every frame kind, and fixed restart-v6/compacted-WAL-frame-v2 plus predecessor v5/v1 pairs seal logical replay-offset semantics |
| Authority-clock durable-state binding | `storage` | opaque 32-byte single-authority identity or Raft SHA-256 derivation domain `argmin-control-plane-clock-checkpoint-raft-v1\0`; carried without an inner marker | Recorded: a fixed Raft derivation seals the domain, field order, lengths, and byte order, while one fixed single-authority value is byte-identical across identity v1, initialization marker v1, clock checkpoint v2, and journal record v2 |
| Authority-clock restart checkpoint | `storage` | magic `ARGCPCLK`; checkpoint encoding 2 | Recorded: exact absent/present v2 bytes, typed marker rejection, storage-owned startup classification, prepared-Raft v1/v3 no-open/no-publication evidence, and complete standalone-process v1/v3 rejection before authority open, recovery, mutation, listener binding, or serving |
| Single-authority durable identity | `storage` | magic `ARGCPID\0`; identity encoding 1 | Recorded: exact v1 bytes, owner-typed framing/version rejection, and complete standalone-process v0/v2 rejection before state creation, replacement, listener binding, or serving |
| Single-authority initialization marker | `storage` | magic `ARGCPINI`; marker encoding 1 | Recorded: exact v1 bytes, owner-typed length/framing/version rejection, binding-mismatch rejection before replay, and complete standalone-process v0/v2 rejection before journal repair, mutation, replacement, listener binding, or serving |
| Single-authority journal file | `storage` | magic `ARGCPSJL`; file encoding 2 using the shared durable-journal frame stream | Recorded: exact current checkpoint/command bytes, typed header rejection, owner-specific zero/maximum frame-length semantics, record-decoding precedence, and complete standalone-process v1/v3 rejection before replay, torn-tail repair, mutation, replacement, listener binding, or serving |
| Single-authority journal record | `storage` | magic `ARGCPSJR`; record encoding 2 | Recorded: exact checkpoint/command bytes, owner-typed framing/version rejection, complete semantic-invalidity coverage, and standalone-process v1/v3 rejection before inner-command decode, replay, torn-tail repair, mutation, replacement, listener binding, or serving |
| Raft peer transport record | `storage` | untagged big-endian `u32` length prefix under the private `argmin-raft/1` TLS ALPN; the production record contains shared authentication envelope 2 | Recorded: exact framing, owner-typed empty/truncated/oversized rejection, and authenticated-server no-auth/no-dispatch evidence; incompatible framing changes advance peer RPC 4 and the independently inventoried Raft ALPN baseline |
| Raft peer RPC frame and payloads | `storage` | magic `ARGMINCPRAFTPEER`; peer RPC encoding 4, carried as the payload of shared authentication envelope 2 | Recorded: owner-typed marker/version rejection, a sealed all-frame/all-operation v4 aggregate covering the complete peer-applicable logical grammar, exact v3 and v2 aggregates retained, and correctly re-signed v1/v2/v3/v5 rejection before OpenRaft dispatch, checkpointing, publication, or response write |
| Shared OpenRaft logical value encoding | `storage` | untagged big-endian OpenRaft primitive and wrapper codecs; the exact peer RPC 4, Raft restart artifact 6, and Raft WAL frame 2 dependency set varies by codec as recorded below | Recorded: containing-format aggregates seal every shared value and option branch; the alpha.37 configurable entry-payload type remains bound to all three containing versions, with exact previous-format evidence retained. The alpha.35-to-alpha.37 review found no change to the encoded OpenRaft value types, so the containing versions remain unchanged |
| Raft restart artifact | `storage` | magic `ARGMINCPRAFT`; restart encoding 6 | Recorded: a sealed four-artifact v6 aggregate covers every field, entry kind, vote boolean, and both arms of all eight production-registered optional sites; exact v5 and v4 aggregates remain pinned, while typed malformed-frame rejection and complete noncurrent-version rejection before restore, WAL replay/repair, durable mutation, or authority construction are pinned |
| Raft restart sentinel | `storage` | magic `ARGMINCPRAFTSEEN`; sentinel encoding 1 | Recorded: exact current bytes, typed malformed-frame rejection, direct old/new rejection, and complete startup rejection beside both a current artifact and a missing artifact are pinned without durable mutation or authority construction |
| Raft WAL file | `storage` | magic `ARGMINCPRAFTWALFILE`; file encoding 2 using the shared durable-journal frame stream | Recorded: exact current all-record bytes, typed production-reader rejection, fixed restart-offset semantics, and complete restart v1/v3 rejection before replay, torn-tail repair, mutation, or authority construction are pinned |
| Raft WAL frame and records | `storage` | magic `ARGMINCPRAFTWAL`; frame/record encoding 2 | Recorded: a sealed current aggregate covers every record and entry-payload kind plus both optional arms; the exact frame-v1 full file and compacted suffix remain pinned and rejected, while typed malformed-frame rejection and complete restart v0/v3 rejection before replay, repair, mutation, or authority construction are pinned |
| Standalone route identity and initialization marker | `storage` | static route-map digest 3; combined-route digest 3; shared artifact format 3 with distinct identity/initialization magic values | Recorded: exact current identity, marker, static digest, and combined digest fixtures; separate marker magic/version failures; exact versions 2/4; deterministic post-metadata truncation/extension rejection for both artifacts |
| User and system object metadata | `server-core` | user metadata 1; system metadata 1 | Recorded |
| Shared checksum algorithm/type tag encoding | `checksum` | untagged `u8` algorithm tags 0-9, type tags 0-1, and absent-type sentinel 255 | Recorded: one checksum-owned production definition generates the complete registry plus encode/decode methods, an exact owner fixture pins every tag and the absent sentinel, direct enum casts are absent, and fixed production fixtures bind representative tags to PG schema v9, metadata-command v12, storage-RPC v28, canonical-state v8, and metadata-checkpoint v6, with all prior RPC/command/checkpoint evidence retained. |
| Encrypted checksum-metadata plaintext frame | `server-core` | checksum metadata 1; version, algorithm/type tags, big-endian `u16` UTF-8 value length, and value | Recorded: the shared name, private typed decoder, exact all-tag/option/value corpus, malformed matrix, redacted public mapping, and effective 65,514-byte value bound are pinned; correctly authenticated versions 0/2 in both current outer profiles are rejected through key-aware Head/Get and Copy source paths before response or destination mutation |
| SSE-C checksum-sealing profile | `server-core` | AES-256-GCM with 12-byte nonce and 16-byte tag, selected by outer SSE-C state 7. Provisional binding uses AAD `argmin:sse-c:checksum:v1`; committed-object binding uses the V2 checksum-purpose subject | Recorded: the exact legacy end-to-end vector remains pinned. Standard-object terminal paths rewrap the same DEK and reseal checksum metadata under one exact storage-minted object subject when customer-key authority is available; production reads open committed payload/checksum state only through that subject and reject crossed subjects and subjectless committed reads. Multipart upload and part state remains provisional until terminal completion. AWS-compatible CompleteMultipartUpload without repeated SSE-C headers and without checksum metadata retains only the exact durable provisional upload state because the server cannot unwrap the customer DEK. |
| SSE-S3 checksum-sealing profile | `server-core` | AES-256-GCM with 12-byte nonce and 16-byte tag, selected by outer SSE-S3 state 5. Provisional binding uses AAD `argmin:sse-s3:checksum:v1`; committed-object binding uses the V2 checksum-purpose subject | Recorded: the exact legacy end-to-end vector remains pinned. Every standard-object terminal path, including CompleteMultipartUpload, rewraps the same DEK and reseals checksum metadata under one exact storage-minted object subject; production reads open committed payload/checksum state only through that subject and reject crossed subjects and subjectless committed reads. Multipart upload and part state remains provisional until terminal completion. |
| Object encryption state | `storage` | SSE-C 7; SSE-S3 5, each containing the sole current `SegmentPayloadCodec` tag (`Cobblestone256SegmentV1 = 2`), `ObjectEncryptionKeyBinding` (`ProvisionalV1 = 1`, `ObjectSubjectV2 = 2`), and a stable random 128-bit encryption-instance identity distinct from the DEK-wrap nonce | Recorded: exact current and v6/v4 and earlier predecessor bytes and rejection are pinned. The retired whole-segment codec tag 1 and unknown codec/key-binding tags are rejected rather than dispatched. Exact retired SSE-C and SSE-S3 whole-segment ciphertext vectors, including their key/nonce-prefix/AAD construction parameters, remain literal immutable rejection/reference evidence even though no compatibility reader exists. Construction requires the writer's canonical zero-nonce/empty-ciphertext absence representation. The storage-owned transition accepts only exact provisional subject provenance and is one-way. Profile-aware geometry is used by stream append, retained payload reads, scavenger/backfill references, and buffer bounds. Production writers generate the encryption identity separately from the wrap nonce so terminal subject binding does not change already-encrypted segment subjects. The independently self-describing nested bump leaves PG schema 9, metadata-command 11, storage-RPC 27, canonical-state 8, and checkpoint 6 unchanged while retaining prior nested-state composites as immutable rejection evidence. The separately versioned canonical object-encryption subject is V2; exact V1 object/purpose bytes and the V1 Cobblestone context/ciphertext remain immutable rejection/reference evidence, while production emits and accepts only V2. |
| Object-tag and bucket-tag durable carrier | `s3-types` | private text frame `ARGMIN-TAGSET/1\n` plus owner-private canonical XML payload | Recorded: exact empty/Unicode/escaping frames, both cardinality profiles, typed framing/payload failures, round trips, and owner-bound API enforcement |
| ACL-grants durable carrier | `s3-types` | private text frame `ARGMIN-ACL-GRANTS/1\n` plus owner-private canonical grant payload | Recorded: exact empty and all-grantee/all-permission frames, typed framing/payload failures, round trips, and owner-bound API enforcement |
| Static cluster manifest schema | `argmin-s3` | required TOML `schema_version = 1` field | Recorded: a bounded structural preflight returns owner-private typed missing/malformed/unsupported-schema results before v1-body deserialization; the complete marker and precedence matrix, versions 0/2 at the runtime loader boundary, and every committed example/generator are pinned |
| Static topology identity digest | `argmin-s3` | private domain `argmin-static-cluster-topology-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex | Recorded: exact pre-hash bytes and digest for a compact production-codec fixture join the aggregate vectors and field-sensitivity matrix; the digest is observed inside storage's certified topology and exact storage/control-plane outer identities |
| Static process identity digest | `argmin-s3` | private domain `argmin-static-cluster-process-identity-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex | Recorded: exact pre-hash bytes and digest for the same compact fixture join aggregate/process-selection coverage, and the result is pinned in exact storage and both established-state control-plane outer identities |
| Static full-config fingerprint | `argmin-s3` | private domain `argmin-static-cluster-full-config-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex; operator version 1 | Recorded: fixed standalone and replicated vectors, collection ordering and field-sensitivity coverage, and an exact `validate` success line pin the explicit fingerprint version beside the digest |
| Static storage identity and initialization marker | `argmin-s3` | magic `ARGSSID\0`; identity encoding 1; the same bytes are retained in each initialized PG | Recorded: exact v1 bytes, private typed framing/field/version failures, bounded regular-file admission, and versions 0/2 rejected from both initialization markers and completed identities before PG or identity mutation |
| Static control-plane outer identity | `argmin-s3` | magic `ARGSCPID`; identity encoding 2 with a trailing lowercase-hex SHA-256 digest | Recorded: exact established and unestablished v2 bytes, private typed integrity/framing/field/version failures, bounded regular-file admission, and correctly resealed versions 1/3 rejected through initialization, establishment, and the production Raft startup gate before authority opening or durable mutation |
| Temporary-credential session token | `auth` | `ARGST1` envelope / version 1 | Recorded |
| Internal TLS protocol identifiers | `storage` | storage RPC `argmin-storage-rpc/1`, control-plane RPC `argmin-control-plane/1`, and Raft peer `argmin-raft/1` | Recorded: one private exhaustive registry and conspicuously named exact fixture own all three identifiers; each production TLS 1.3 client/server profile negotiates its exact current value, while adjacent `/0` and `/2` peers are rejected in both directions before application framing |

### Versioned-format bump regressions

Each format owner must give its bump test a conspicuous policy name, following the form
`current_<format>_matches_frozen_versioned_manifest_and_requires_version_bump`. A leaf-format test
selects immutable evidence by the writer's current version. A composite test selects immutable
outer-grammar evidence by the outer version and an append-only exact fixture by the complete
relevant version vector. Adding a field, variant, message kind, tag, domain, framing rule, or other
incompatible representation detail while leaving its owning version unchanged must fail. An
independently versioned inner change appends a vector fixture instead. Neither repair rewrites an
old entry.

Maintain every historical entry permanently. They provide old/new rejection inputs immediately
and become golden upgrade inputs for durable formats if migration support is later introduced.
Transport formats may remain current-version-only at runtime while still preserving old fixtures
that prove unsupported versions fail before authentication-sensitive dispatch or mutation.

### Internal TLS protocol identifier evidence (2026-08-22)

These three ALPN values are independently versioned transport markers. They are not configuration,
and the protocol number does not inherit from the nested RPC frame version. Unix transports have
no equivalent negotiation marker and remain an identical-binary protocol until one is designed.

| Format | Current identifier and writer | First rejecting reader | Permanent evidence | Advancement rule |
| --- | --- | --- | --- | --- |
| Storage-node RPC TLS protocol | Private `InternalTlsProtocol::StorageRpc` emits exact bytes `argmin-storage-rpc/1`. The storage-owned client endpoint and server-listener profile constructors install it as their sole ALPN under TLS 1.3. | Both the client connect path and accepted server stream require the exact negotiated registry value after the handshake and before returning a stream to storage-RPC framing. Configured profiles are also rejected unless their sole offered value is the current registry value. | Recorded. The exhaustive registry fixture pins the exact identifier and complete three-protocol set. A production client/server profile handshake negotiates the current bytes. Cloned peer profiles offering adjacent `/0` and `/2` values are rejected in both client and server directions without application bytes. Existing TLS 1.2-only, profile-shape, transport, deadline, and complete RPC exchange tests remain. | Any incompatible identifier or TLS-profile semantic change advances this `/1` protocol to a new value, retains the exact current and adjacent rejection fixture append-only, and does not add fallback negotiation. The independently versioned storage-RPC frame advances only when its own grammar changes. |
| Control-plane RPC TLS protocol | Private `InternalTlsProtocol::ControlPlaneRpc` emits exact bytes `argmin-control-plane/1`. The storage-owned logical client endpoint and role-aware server-listener constructors install it as their sole ALPN under TLS 1.3. | Client connection and server worker admission both require the exact negotiated registry value before frame read, authentication, authority confirmation, dispatch, or response publication. | Recorded. The exhaustive registry fixture pins the exact identifier. Production endpoint/listener profiles negotiate it in a real current/current handshake; adjacent `/0` and `/2` peers are rejected in both directions without application bytes. Existing missing-ALPN server admission proves the worker exits before frame authentication or authority confirmation, while complete TLS exchange and deadline/failover tests remain. | Any incompatible identifier or TLS-profile semantic change advances this `/1` protocol independently, retains current and adjacent rejection evidence, and adds no fallback negotiation. Control-plane RPC frame v18 and authentication-envelope v2 advance only for their own representation changes. |
| Raft peer TLS protocol | Private `InternalTlsProtocol::RaftPeer` emits exact bytes `argmin-raft/1`. Storage-owned Raft peer endpoint and listener constructors install it as their sole ALPN under TLS 1.3. | The peer client rejects a noncurrent negotiation before writing the transport record; the peer server rejects it before authentication-envelope reading, OpenRaft dispatch, checkpointing, or response publication. | Recorded. The exhaustive registry fixture pins the exact identifier. Production peer client/server profiles negotiate it in a real current/current handshake; adjacent `/0` and `/2` peers are rejected in both directions without application bytes. Existing missing-ALPN client/server tests retain no-frame/no-authentication behavior and complete authenticated peer exchange coverage. | Any incompatible identifier or TLS-profile semantic change advances this `/1` protocol independently and retains current plus adjacent rejection evidence. The untagged transport record, peer RPC v4, and shared authentication envelope v2 follow their separate dependency rules unless their bytes or semantics also change. |

The registry module is private and every production negotiated-ALPN comparison uses its typed
protocol selection. The boundary gate rejects any duplicate internal identifier in another crate,
including benchmarks, and rejects making the registry module or type public. The cryptographic
benchmark uses its own `argmin-crypto-bench/1` identifier and therefore cannot accidentally become
an alternate storage-RPC implementation.

### PG SQLite schema-version manifest and bump regression

The `PRAGMA user_version` check alone does not prove that the schema associated with that version
is unchanged. The addition of `metadata_command_pending_slot.publication_started` while
`CURRENT_PG_SCHEMA_VERSION` remained 2 demonstrated this failure mode and now defines schema
version 3.

The SQLite-specific baseline is recorded by the owner-local
`current_pg_schema_matches_frozen_versioned_manifest_and_requires_version_bump` policy test:

1. An append-only manifest catalogue is keyed by every historical PG schema version. Version 1
   retains empty ACL defaults and unqualified replica-state hash/digest columns. Version 2 records
   the framed ACL defaults plus `applied_log_hash_encoding_version` and
   `state_digest_encoding_version`. Version 3 adds
   `metadata_command_pending_slot.publication_started`. Version 4 replaces the PG-wide singleton
   bucket-delete finalizer claim with one claim per exact bucket incarnation. Version 5 adds the
   integrity-bound fixed-width pending-command route-dependency sidecar used by lease-critical
   heartbeat collection. Version 6 adds the fixed-width pending-command reclaim-reference count
   and page table used by bounded scavenger scans. Version 7 removes plaintext payload rows,
   requires encryption tags 1/2 plus state for every payload-bearing object/upload/session, and
   represents delete markers with null encryption columns. The schema-7 object-write generation
   high-water is consumed by both committed objects and durable payload reservations, preventing
   encryption-subject reuse after terminal cleanup; its frozen physical column name remains
   `max_committed_generation`. Version 8 adds the non-null
   `stream_uploads.bucket_incarnation_generation` field so multipart segment authority is bound to
   the bucket incarnation captured when the durable session was created. Version 9 adds the
   durable segment integrity witnesses. Version 10 adds the stream allocation issuer node and
   process lifetime, and advances the replica-state canonical-digest constraint to version 9.
2. The test creates a fresh current database through the production schema initializer, reads the
   complete `sqlite_schema` catalogue through storage-owned code, canonicalizes it deterministically,
   and requires exact equality with the manifest selected by `CURRENT_PG_SCHEMA_VERSION`.
3. The catalogue retains every user table, index, view, and trigger. Complete normalized `CREATE`
   statements seal columns, defaults, constraints, foreign keys, strict/rowid properties, view and
   trigger bodies, and ordinary indexes. Selecting by owning table also retains SQLite-created
   primary/unique auto-indexes whose own SQL text is null.
4. Fresh construction separately proves that it writes version 10 to `PRAGMA user_version`.
   Nonempty version-zero stores and versions 1 through 9 and 11 remain unsupported and fail
   closed. Any later schema change with the version constant left unchanged fails against the
   frozen manifest.
5. Every historical manifest remains permanent. The repair for an intentional physical change is
   to add the next version and append its manifest, never to rewrite an existing entry. These
   manifests become inputs to golden-store and upgrade tests when migrations are deliberately
   implemented.

This current-format bump regression is distinct from future migration work. The manifest freezes
complete trigger bodies as part of each schema version; the upgrade plan will additionally define
how a supported old store with an old trigger generation is recognized, migrated, and recovered
after a crash.

### Metadata-command family evidence inventory (2026-08-08)

The former combined metadata-command row contains two independently versioned, self-describing
records plus one untagged durable hash-chain representation. All are private to `storage`; neither
self-describing record has an older-version reader or a default-version fallback.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Applied metadata-command envelope | Private `METADATA_COMMAND_MAGIC` followed by little-endian `METADATA_COMMAND_ENCODING_VERSION = 12` in `metadata_command.rs` | `canonical_command_bytes()`, reached through `MetadataCommandEnvelope::command_bytes()` before pending-slot, applied-log, transfer, or storage-RPC publication | `decode_metadata_command_log_entry_header()` for retained/applied log inspection and `decode_metadata_command_envelope()` for pending-slot, scavenger, transfer, and storage-RPC use; persistence paths verify the separately stored CRC64 before either decoder | Recorded. V12 adds the exact stream payload generation; the literal v11/SSE-S3-v5 corpus remains rejection-only. V11 added the optional, versioned per-segment shard-integrity witness. Stable CRC64 fixtures cover every current payload kind and representative nested branches; every fixture round-trips both decoders. The append-only v10 corpus is regenerated with the exact former grammar, omitting witness fields, and remains immutable rejection evidence beside the v9, v8, and v7 corpora. Owner-local persistence fixtures reseal noncurrent pending slots and applied-log rows, including the applied hash chain, and prove recovery rejects them without changing durable rows, replica state, or materialized state. Correctly authenticated current storage-RPC frames carrying independently checksummed noncurrent envelopes are rejected before mutation dispatch and leave the durable command log and replica state unchanged. | None for the current v12 baseline. A future incompatible envelope change advances this inner version and appends permanent old/new fixtures; it does not add an older-version reader. |
| Abandoned metadata-command record | Private `ABANDONED_METADATA_COMMAND_MAGIC` followed by little-endian `ABANDONED_METADATA_COMMAND_ENCODING_VERSION = 2` in `metadata_command.rs` | `abandoned_command_log_bytes()`, reached through `MetadataCommandEnvelope::abandoned_log_bytes()` before terminal-log persistence | `decode_metadata_command_log_entry_header()` after the separately stored CRC64 is verified by `PgStore::verify_metadata_command_log_entry()` | Recorded. The unchanged V1 literal remains rejected; V2 pins marker/version, command identity, original CRC64 and full original-command SHA-256. Direct tests cover truncation, unknown magic, trailing data and unsupported 0/1/3; persisted resealed rejection leaves state and recovery hashes unchanged. A frozen V2/applied-V13 composite pins digest derivation, and compensated-CRC proof substitution is rejected using retained rows and compacted receipts. | Future incompatible changes advance this inner version and append evidence, never a CRC-only fallback or older-version reader. |
| Metadata-command log hash chain | Private `ARGMIN-METADATA-COMMAND-LOG-V1` domain inside `metadata_command_log_hash()`; raw PG columns remain CRC64 integers while every exported value is the opaque carrier `MetadataCommandLogHash` version 1 | Applied publication and contiguous-tail advancement compute the hash before publishing it in the schema-v7 log/replica state; abandoned rows may first be recorded with null chain fields and are hashed when the contiguous tail advances | Log-suffix validation and abandoned-tail recovery recompute the chain before advancing durable replica state; transfer, checkpoint, runtime-map, control-plane, and RPC readers reject a noncurrent carrier before comparison or publication | Corrupt durable hash and unproven-prefix tests establish fail-closed recovery and transfer behavior. An exact v1 hash golden seals the domain, field order, little-endian integer widths, and CRC64 result. Exact carrier fixtures and wrong-version tests cover the direct containers advanced in the coordinated slice. | Recorded for the carrier introduction. A later hash-algorithm change advances only the inner version while the fixed version-plus-`u64` carrier shape remains unchanged; raw command-log columns remain bound to the PG schema. |

The applied envelope is persisted in pending-slot and metadata-command-log rows and is nested inside
storage-RPC and peering-transfer payloads, but it carries its own marker and version. Its version is
therefore authoritative for its bytes; an incompatible command-envelope change does not silently
rely on the SQLite schema or outer RPC-frame version. The abandoned record likewise remains
self-describing inside the metadata-command log. Materialized metadata checkpoints do not contain
either command-log representation. The later storage-RPC audit must still verify that its containers
do not bypass the inner applied-envelope decoder before dispatching the contained command.

### Cleanup-owner transition baseline (2026-10-29)

Before changing the reservation/session/append layouts for cleanup windows,
[`metadata_command_v11_sse_s3_v5_object_corpus.hex`](../crates/storage/src/metadata_command_v11_sse_s3_v5_object_corpus.hex)
preserves all 30 specimens from `metadata_command_object_encoding_is_stable` as
independent canonical **command bytes**, without the additional checksum trailer
returned by `MetadataCommandEnvelope::canonical_bytes`. Each line records its
case index and the existing CRC64-NVME checksum, retained unchanged in
`IMMUTABLE_V11_SSE_S3_V5_OBJECT_CHECKSUMS`.
The source writer is the unchanged implementation at `bf558e38`; capture used
the existing test's deterministic inputs, not a reconstruction of a retired
writer. The original checksum assertions passed during capture.

The file SHA-256 is
`ddeda94e9370300e44e2b38b24e808542251bc9db59dfdb01965767f28b4c9be`.
At capture the production writer matched every specimen exactly and a separate
reader started from the literal bytes. With the v12 advance below, both production
readers now reject these unchanged v11 bytes. Their checksum constants and the
file remain immutable; the current v12 reader has separate literal evidence.

This is the representative object/session corpus, including reservation, release,
stream creation, append, abort and terminal publication. It is **not** a new claim
of every optional branch, every command kind, or every RPC/checkpoint container;
the existing family evidence and containing-format audit remain required. These
are codec specimens, not payload-bearing fixtures or proof that each decoded
command can be applied to arbitrary durable state. No format version or production
writer changes in this evidence-only slice.

### Metadata checkpoint and canonical-state evidence inventory (2026-08-08)

The former combined checkpoint/canonical-state row contains a serialized checkpoint payload and a
canonical digest hierarchy. The coordinated baseline now gives both an authoritative private
version boundary; the table records the implemented first readers and evidence.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Metadata checkpoint payload | Private fixed magic `ARGMCPKT`, big-endian `u16` `METADATA_COMMAND_CHECKPOINT_ENCODING_VERSION = 6`, and integrity domain `argmin.metadata.command-checkpoint`; versions 1 through 5 denote rejected prior representations | `PgStore::metadata_command_checkpoint()` constructs and verifies the logical checkpoint; `record_metadata_command_checkpoint()` writes the framed payload to SQLite, and the same owner codec is nested in storage-RPC checkpoint messages | `decode_metadata_command_checkpoint_payload()` checks the complete magic and version before reading logical fields or allocating checkpoint tables/blocks. `MetadataCommandCheckpoint::verify()` recomputes a seal which includes the same marker and version. Catalogue loading skips invalid frames, while install RPC dispatch cannot begin until decoding succeeds. | A production-generated checkpoint verifies and seals exact current v6/SSE-S3-v3 integrity CRC, length, and SHA-256; the former v6/SSE-S3-v2 composite, v5/SSE-C-v3 and v5/SSE-C-v4 predecessor composites, and earlier v2, v3, and v4 tuples remain immutable evidence. Typed direct fixtures reject missing/truncated/unknown magic, unframed v1, noncurrent proof carriers, and correctly resealed framed versions 1 through 5 and 7. Catalogue fixtures persist unsupported frames and prove they are excluded without replica-state change. Authenticated peering install proves rejection before destination mutation. Complete stream-session restoration includes the bucket-incarnation field; multipart restore/replay coverage remains. | Recorded. Version 6 binds the schema-9 segment-integrity witness representation while the independently self-describing encryption-state version selects its nested grammar. Version 5 remains immutable evidence for the schema-8 stream-session incarnation representation. Version 4 remains immutable evidence for the encrypted-live/payloadless-marker row inventory. Transfer-only fields remain projected out of canonical-state v8. The inner checkpoint version is authoritative for its own grammar. |
| Canonical metadata state digest | Private domain `argmin.metadata.pg-state`; opaque fixed-width `CanonicalStateDigest` contains `METADATA_CANONICAL_STATE_ENCODING_VERSION = 8` plus one `u64` value | SQLite digest triggers and owner refresh paths produce tagged row/table digests and the final typed digest; schema-v9 replica state persists its version, and checkpoints and `PgMetadataProof` carry the complete typed value | Owner constructors and every direct container reader require version 8 before comparison, command validation, transfer, route certification, or publication. Raw materialized rows, cached table digests, and command-log pre/post-state columns remain integer details bound to PG schema 9. | The digest-table inventory is explicit and now includes `shard_integrity` for object, multipart-part, and stream-upload segment rows; incremental/cache equivalence and every materialized family remain covered. Exact v8 row/table/aggregate composites, fixed carrier bytes/text, noncurrent rejection fixtures in checkpoint, RPC, runtime config, command, control-plane state/RPC, and route paths, and install rollback tests seal the coordinated boundary. Checkpoint v6 separately carries transfer-only fields excluded from replicated canonical state. | Recorded for version 8 and the fixed version-plus-`u64` carrier. Version 8 adds the durable segment-integrity witness columns to the logical row domain. Version 7 remains immutable evidence for the schema-8 stream-incarnation representation. Containing versions remain stable when their carrier field grammar is unchanged. |

The row-value tags, table-digest tags, table inventory, column order, and blob/text length encoding are
subformats of canonical-state encoding 8 rather than independent public versions. Any incompatible
change to them advances `CanonicalStateDigest`'s inner version. The checkpoint checksum remains an
integrity seal, not a substitute for its readable frame marker.

### Metadata checkpoint and proof-carrier design decision (2026-08-09)

Use independent storage-owned inner versions rather than binding every future change to every
outer container:

- `MetadataCommandLogHash` is an opaque fixed-width value containing private `u8` encoding version
  1 and one `u64` hash. Its version is independent of the current metadata-command envelope
  version 6 and the coordinated target version 7.
- `CanonicalStateDigest` is an opaque fixed-width value containing the canonical-state encoding
  version as a private `u8` and one `u64` digest. Existing evidence describes unqualified
  version-4 values; the coordinated carrier/tag/ACL implementation first writes the opaque value
  as version 5 because the canonical row bytes change in that same slice.
- `MetadataCommandCheckpoint` is encoded only through a private `ARGMCPKT` plus big-endian `u16`
  version-3 frame. Version 1 remains assigned to the former unframed bytes and version 2 to the
  incomplete canonical-column-only checkpoint; the v3 marker/version participates in the
  integrity seal.
- `PgMetadataProof` contains the applied index plus the two opaque versioned values. It does not
  expose constructors or fields that can combine an unqualified hash or digest with a proof.

Binary container codecs write each fixed-width carrier as exactly one `u8` version followed by its
`u64` value using that container's established byte order for the value. Text containers write the
canonical unsigned-decimal `u8` version as its own field immediately before the canonical
unsigned-decimal `u64` value. Route-digest v3 hashes the `u8` version before the corresponding
`u64` value in that order. There is no public universal carrier byte codec. Exact-version equality
is required before hash/digest comparison. Empty/genesis proofs are constructed by the owner with
both current versions; zero is not a versionless escape.

Raw-to-current carrier issuance is capability-bound to the algorithm owners. The metadata-command
hash owner alone can issue a current `MetadataCommandLogHash` from a newly computed hash, while the
PG-store owner alone can issue either carrier when decoding or recomputing its schema-bound raw
state. Exact-version container decoders may reconstruct carriers only from the encoded version and
value together. Metadata transfer, peering, node-client, and storage-RPC paths carry those typed
carriers end to end; the manually entered PG-admin proof requires an explicit version beside every
value and rejects a noncurrent version before constructing the proof. The boundary checker
allowlists those owner and decoder sites and rejects another raw-to-current issuer.

Raw SQLite `metadata_command_log` hash and pre/post-state columns, cached row/table digests, and
materialized metadata rows remain integer implementation details bound to the PG schema. The
replica-state row adds both version columns and decodes its integers into the opaque types. Every
production value leaving the PG owner—including replica state, checkpoint state, retained command
ranges, transfer bases, expected pre/post-state values, and recovery evidence—uses the typed values
or carries an exact typed base proof that unambiguously governs the contained raw range. A batch
without such version context is invalid. This prevents different algorithms from being compared
merely because they both currently produce `u64`.

The carrier introduction and tag/ACL framing form one atomic baseline change. They advance this
exact direct dependency set together:

- PG schema 1 to 2, adding the replica-state version columns and binding all raw PG digest/hash
  columns to that schema while selecting the framed tag/ACL rows;
- applied metadata-command envelope 6 to 7 for the newly framed tag/ACL values;
- canonical metadata-state encoding 4 to 5 and checkpoint frame 2, with checkpoints carrying both
  versioned proof values and the framed canonical rows;
- storage-node persisted runtime configuration v4 to v5, adding both proof versions to every
  present metadata-read route;
- storage-RPC frame v16 to v17 for proof, expected-digest, retained-range, transfer, recovery, and
  checkpoint payloads;
- control-plane logical state v27 to v28, command envelope v14 to v15, and control-plane RPC v13
  to v14 wherever they directly encode a `PgMetadataProof` or either carrier;
- runtime-map content/current-state, static-route-map, and standalone-combined-route digest domains
  from v2 to v3 because their canonical proof grammar changes; and
- the standalone identity/initialization artifact from v2 to v3 so an artifact using the previous
  hidden route-identity grammar reaches typed version rejection rather than an identity mismatch.

The replicated snapshot frame remains v1 because it contains the already self-describing logical
state; Raft restart/WAL/peer containers likewise retain their versions when they contain only a
self-describing control-plane state, command, or snapshot frame. Storage/control-plane
authentication bindings retain their versions when their framed payload grammar is unchanged.
Their immutable outer-grammar fixtures remain unchanged. Each appends a composite fixture keyed by
the new complete version vector to prove the new current nested versions are present, while
retaining the fixture for the preceding vector.

The coordinated implementation replaced the former unversioned proof triples at every container
listed above. Owner fixtures now seal the versioned carrier bytes independently in the big-endian
control-plane command and RPC codecs, the little-endian storage-RPC codec, canonical control-plane
state, runtime configuration, checkpoints, and route digests. Each first reader has a focused
noncurrent-carrier fixture; there is no unversioned constructor or comparison path.

After this one-time change, advancing log-hash version 1 or canonical-state version 5 does not
advance an outer format while the version-plus-`u64` carrier shape and its position remain stable.
Route digests naturally change because they hash both inner versions and values, but their v3
grammar remains unchanged. A change in carrier width, ordering, optionality, or container field
position still advances that direct container. Changing checkpoint payload structure advances the
checkpoint frame from current version 3 unless a containing length/framing rule also changes. There
are no fallback readers and no mixed-version comparison or translation paths.

### Storage-node persisted runtime-config evidence inventory (2026-08-09)

The V5 entries below retain the earlier evidence inventory. The recovery-report
SHA-256 addition now requires V6; see the 2026-11-10 coordinated correction above.
Its recovery record adds a sixth field, so this is an outer grammar change,
not merely an inner-proof version advance.

The proof-carrier audit found one additional independently versioned direct container that the
initial baseline matrix omitted.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Storage-node persisted runtime configuration | Private first line `argmin-storage-node-runtime-config-v5`, followed by canonical labeled text fields and route records; a present metadata-read route stores node, log index, log-hash version/value, and state-digest version/value as canonical decimal integers | `StorageNodeProcessConfig::persist_control_plane_runtime_config()` calls `encode_control_plane_runtime_config()`, writes and syncs a private staging file, atomically replaces the current file, and syncs the directory before an installed refresh becomes the restart baseline | The bounded regular-file loader parses the combined magic/version before node/epoch/validity/EC/path/PG/route state, then requires a complete current proof carrier before constructing `PgMetadataProof`. Control-plane-managed restart performs this read under the data-directory lock before advancing the incarnation, opening PG storage, or installing route authority. | Owner tests cover exact v5 text; both current and historical routes with present/absent proofs; malformed/unknown magic; versions 4/6; missing, partial, and noncurrent carriers; bounded count/file/type/symlink/FIFO handling; staging replacement; refresh publication; persisted restart; mismatch detection; and installation/admission ordering. | Recorded for v5. Later inner-version changes preserve runtime-config v5 while the fixed carrier field count/order remains unchanged. |

### Storage-node RPC and authentication evidence inventory (2026-08-09)

The former combined storage-node RPC row contains three storage-specific formats. The outer
transport frame carries a shared control-plane authentication envelope whose payload is the
storage-specific binding, and that binding embeds the storage-RPC frame. The shared authentication
envelope is a fourth format and remains in the later shared authentication-envelope audit rather
than being counted twice here.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Storage-node RPC frame | Private length-prefixed `STORAGE_RPC_FRAME_MAGIC = argmin-storage-rpc-frame` followed by little-endian `STORAGE_RPC_FRAME_ENCODING_VERSION = 32` | `encode_storage_rpc_frame()` writes v32 and seals version, request ID, message kind, payload length, and payload with CRC64 before Unix or authenticated binding publication | `decode_storage_rpc_frame()` returns typed `Truncated`, `UnknownMagic`, `UnsupportedVersion`, checksum, and structural errors before payload decoding. The unauthenticated streaming reader validates the exact marker and version immediately after reading them, before request ID, message-kind interpretation, payload-length admission, allocation, or dispatch. Authenticated requests reach the same decoder inside `decode_binding()` only after the signed envelope is authenticated. | Recorded. The current policy test seals exact v32 frame bytes, while v17 through v31 remain immutable predecessor evidence. Exact v22 through v31 frames are retained and rejected by the production frame reader; the v19 pending-slot payload carrying a v8 command and v23 payload carrying a v9 command are independently retained and rejected by the production payload reader. V23 removed plaintext state; v24 added stable streamed-PutObject append authority; v25 added the immutable UploadPart payload generation to finalization snapshots; v26 carries the exact UploadPart session, upload, part-generation, incarnation, geometry, and encryption authority to append preparation. Direct fixtures reject versions 16 through 31 and 33, trailing bytes, unknown/retired kinds, kind tampering, checksum failures, and payload-bound violations. Server fixtures carry correctly resealed noncurrent frames through unauthenticated and authenticator-valid paths and prove rejection before mutation. | Recorded for v32. V32 adds the complete bucket-write proof to the Direct PUT generation builder; its raw request cap includes the maximum proof encoding. Both deadline branches, truncation/trailing rejection and exact maximum framing are pinned. V31 adds the primary-owned stream append builder (kind 177), with an exact target/segment, bounded integrity witness and portable deadline. Eight request specimens cover both targets and optional witness/deadline branches; the framed cap admits the maximum encoding and rejects one byte more. V30 adds the stream-creation build deadline, retaining v29 specimens and the previous payload cap plus 17 deadline bytes. V19 binds absolute operation deadlines, v20 preserves the trailing replica-log gap, v21 removes caller-selected shard identity, v22 pages the complete scavenger reference inventory, v23 removes plaintext payload state, v24 binds streamed-PutObject append preparation, v25 binds UploadPart finalization generation, and v26 binds multipart append preparation to its exact storage-minted subject; v27 carries the durable per-shard integrity witness through read, repair, and scavenger codecs. V28 adds atomic stream-generation ownership to the raw match command and removes the pre-existing-reservation boolean. V29 adds the primary-side Direct PUT generation reservation builder (kind 176), with an expected candidate and portable effect deadline. Its frozen request specimens cover both deadline branches; the maximum request is admitted at the exact kind cap. Future incompatible changes advance the frame and retain exact predecessor evidence; no fallback reader is added. |
| Storage-node RPC authentication binding | Private fixed `STORAGE_RPC_AUTH_BINDING_MAGIC = ARGSRPCB` followed by big-endian `STORAGE_RPC_AUTH_BINDING_VERSION = 2`; it contains topology authority, target node, optional request transcript, and a complete current storage-RPC frame | `encode_binding()` is used by both request and response signing before the bytes become the payload of a shared `ControlPlaneAuthEnvelope` | `decode_binding()` runs only after the shared envelope has been decoded and its authenticator accepted. Its private typed error distinguishes truncated magic/version, unknown magic, unsupported version, and malformed remainder before topology, transcript, or inner-frame parsing. The authenticated boundary deliberately maps all binding-format details to `StorageRpcAuthRejectionReason::Malformed`; failed binding verification prevents `VerifiedStorageRpcFrame` construction and server dispatch. | Recorded. Exact v2 request and response bindings seal topology generation/digest, target node, absent/present transcript tags, transcript bytes, inner-frame length, and a complete fixed v32 frame. The immutable v21 through v31 composites are rejected before the binding can confer verified-frame authority. A separate fixed digest over fixed envelope bytes invokes the production transcript derivation and seals the `argmin/storage-rpc/request-transcript/v1\0` domain, big-endian `u64` envelope length, and exact envelope contribution. Direct fixtures distinguish missing/truncated marker and version, unknown magic, and versions 0/3. Authenticator-valid versions 0/3 pass shared-envelope verification but fail binding decoding before mutation dispatch, replica-state change, or command-log publication. Existing request/response tests retain exact topology, target, operation, sequence, direction, caller credential, and transcript-binding behavior. | None for the current v2 baseline. A future incompatible binding or transcript algorithm change advances binding version 2 and appends permanent exact old/new fixtures; it does not add an older-version reader. The nested storage-RPC frame and shared authentication envelope retain their independent version boundaries. |
| Storage-node RPC authenticated transport frame | Private fixed `STORAGE_RPC_AUTH_TRANSPORT_MAGIC = ARGSRPCA` followed by big-endian `STORAGE_RPC_AUTH_TRANSPORT_VERSION = 1`, envelope length, its bitwise complement, and the shared authenticated envelope | `write_storage_rpc_auth_transport_frame()` writes v1 before Unix or TLS stream publication | The private typed header reader distinguishes truncated magic/version/length fields, unknown magic, unsupported version, invalid length complement, oversized frames, and retained I/O failures. It validates magic and version before length validation, byte-budget reservation, body allocation, authentication, or binding/frame decoding. Existing stream-facing APIs map that owner-local result to their bounded `io::Error` contract. | Recorded. An exact v1 golden seals magic, big-endian version, envelope length, bitwise-complement length, and payload bytes. Direct fixtures distinguish missing/truncated marker and version, unknown magic, versions 0/2, legacy storage-frame magic, corrupt length complement, configured/process byte budgets, allocation ordering, body lifetime, and flush failure. Server fixtures place a current authenticator-valid envelope and current binding/frame inside versions 0/2, prove the transport error wins before envelope authentication, and verify mutation dispatch, replica state, and the durable command log remain unchanged. | None for the current v1 baseline. A future incompatible transport grammar change advances version 1 and appends permanent exact old/new fixtures; it does not add an older-version reader. The shared authentication envelope, storage authentication binding, and storage-RPC frame retain their independent versions. |

The request transcript uses the private byte domain
`argmin/storage-rpc/request-transcript/v1\0`, including that trailing NUL byte, followed by the
authenticated request-envelope length encoded as a big-endian `u64` and then the exact authenticated
request-envelope bytes. Only the resulting untagged SHA-256 output is carried inside binding v2.
Treat that transcript algorithm as a subformat of the binding: any incompatible transcript change
must advance the binding version. Its evidence must include either a fixed transcript-digest golden
over fixed envelope bytes or a fixed request-to-response golden that invokes the production
transcript derivation; a binding fixture containing an arbitrary 32-byte transcript is insufficient.
The topology digest and shared authentication envelope retain their own version boundaries and are
not implicitly versioned by the binding.

### Control-plane logical-state, command, and snapshot evidence inventory (2026-08-09)

The V32/V20 descriptions below are retained predecessor evidence. Current state
is V36 and commands V24; snapshot framing stays V1 with new composites, as
recorded under Peering marker authorization retirement above.

The former combined control-plane logical-state row contains three independently versioned
formats. The command envelope is nested in single-authority journals, OpenRaft entries, restart
artifacts, WAL records, and peer RPC payloads. The replicated snapshot envelope contains the
canonical logical-state text. Both inner formats carry their own current marker, so their readers
remain authoritative wherever an outer durable or wire format embeds them.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Canonical control-plane logical state | Private `CURRENT_CONTROL_PLANE_STATE_VERSION = 32`, emitted as the first canonical text line `version=32` in `control_plane.rs` | `format_snapshot()` produces the only canonical state text used by the single-authority file store, state digests, and the replicated snapshot envelope | `parse_snapshot_without_publication_validation()` rejects a missing marker and every non-32 marker before returning owner-local state; `parse_snapshot()` additionally validates serving invariants. | The current 11,041-byte v32 aggregate has SHA-256 `4888574f68c0793fadb36796c9a7049e62c365c05aa51f54f838531d38ccfb04` and seals singleton unavailable-PG transition state plus exact PG-local metadata log epochs. Immutable v28-v31 aggregates remain rejection-only evidence. Versions 28 through 31 and 33 are rejected without state mutation or publication. | Recorded. Exactly state version 32 is accepted. Any incompatible state grammar or semantic change advances the version and appends immutable old/current evidence; no historical reader is retained. |
| Control-plane command envelope | Private fixed `CONTROL_PLANE_COMMAND_MAGIC = ARGCPCMD` followed by big-endian `CONTROL_PLANE_COMMAND_VERSION = 20`, command tag and payload, then a big-endian CRC64 | `encode_control_plane_command()` is used before single-authority journal publication and in OpenRaft durable and peer-RPC entries | `decode_control_plane_command()` verifies CRC64, then rejects truncated input, bad magic, and every non-20 version before tag or payload decoding. | The sealed 2,799-byte v20 aggregate has SHA-256 `6dc062f304c1471c2aad487cee9bd0cee9135dc308847b3f34fbc66fb19df074`. Unavailable-PG begin and completion are singleton exact-CAS operations. Immutable v15-v19 aggregates remain rejection-only evidence; versions 14 through 19 and 21 are rejected before replay or publication in every containing format. | Recorded. Exactly command version 20 is accepted. Any incompatible command grammar or semantic change advances the version and appends immutable old/current evidence. |
| Control-plane replicated snapshot envelope | Private fixed `CONTROL_PLANE_SNAPSHOT_MAGIC = ARGCPSNP` followed by big-endian snapshot version 1, a length-prefixed canonical logical-state payload, and CRC64 | `encode_control_plane_snapshot()` wraps canonical state v32 for OpenRaft snapshot, restart-artifact, and peer-RPC publication | The decoder rejects malformed or non-v1 framing before parsing state v32, then enforces canonical text and complete state invariants before installation. | Exact v1 goldens retain state v28-v31 as rejection evidence and seal current state v32. Snapshot versions 0/2 and nested state versions 28-31/33 are rejected before OpenRaft dispatch or state replacement. | Recorded. Snapshot framing remains v1; logical state is independently governed by v32. |
| Single-authority journal hash chain | CRC64 over exact canonical state text seeds the chain; CRC64 over the previous big-endian digest plus exact command envelope advances it | Journal-record v2 stores previous/resulting digests around each command | Replay and compaction require exact anchor, continuity, recomputed result, and decodable current nested command before publication. | Current vectors pin state-v32 seed `0xa1abcdf8647851ff`, command-v20 transitions `0x9d275aea18aaabf2` and `0xeff7207256343796`, and exact journal-record-v2 bytes. Complete v31/v19 and earlier seeds, transitions, and records remain immutable rejection evidence. | Recorded. Nested state/command changes advance their own versions; chain algorithm changes also advance journal-record v2. |

The canonical state version is authoritative for the text inside snapshot envelope version 1; an
incompatible logical-state change advances state version 34 even if the snapshot framing is
unchanged. Conversely, a framing/checksum/length change advances snapshot version 1 without
silently changing the inner state version. Command version 22 remains authoritative inside every
single-authority and OpenRaft container. Later audits of those outer formats must verify that they
always delegate to these inner readers before applying or publishing the contained state, but they
do not need to duplicate the inner byte encoding.

The single-authority chain is deliberately an outer-bound subformat of journal-record version 2,
not a fourth independently framed record. State version 34 and command version 22 still govern
their own bytes, while journal-record version 2 governs how those bytes seed and advance the chain.
Changing a nested state or command encoding advances its own version; changing the chain algorithm
or the way those encoded bytes contribute to it advances the journal-record version as well.

### Control-plane RPC and shared-authentication evidence inventory (2026-08-09)

Current control-plane RPC is V20. The rows below describe historical V18
evidence; V19 added mandatory recovery SHA-256. V20 registers the Peering
primary selection read. Authentication framing remains V1.

The former combined control-plane RPC/authentication row contains an outer control-plane RPC frame,
an untagged control-plane-specific authenticated payload binding, and a shared authentication
envelope. The shared envelope is also used by storage-node RPC authentication and Raft peer RPC;
it has one owner and one version audit here rather than being counted again in each consuming
protocol.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Control-plane RPC frame and operation payloads | Private `CONTROL_PLANE_RPC_MAGIC = argmin-control-plane-rpc` followed by a big-endian `CONTROL_PLANE_RPC_VERSION = 18`, big-endian kind and payload length, and a big-endian stored CRC64 computed over the magic plus little-endian version/kind/length and the payload | `encode_control_plane_rpc_frame()` is the common Unix/TLS request and response writer. The same v18 boundary governs every `ControlPlaneRpcKind` request payload, success response, semantic error response, and nested runtime-map/diagnostic representation. | `read_control_plane_rpc_frame_with_reservation()` validates the exact magic and version before interpreting the kind or payload length and before byte-budget reservation, payload allocation, authentication, or dispatch. Every non-v18 version is rejected through the private frame-format error. | Recorded. The current 14,125-byte v18 aggregate has SHA-256 `d6a3d04b98c7d2a2c6dfdcbc2e38a4d5fa5d45512235b33b0f40bbd0ba84f3ab` and covers every accepted kind, request, success codec, semantic response status, runtime-map branch, exact transition mutation binding, and transient authority-clock layout. Immutable v14-v17 frames and operation aggregates remain rejection-only evidence; correctly checksummed v13-v17/v19 fixtures reject before byte reservation or mutation. | Exactly RPC version 18 is accepted. Any incompatible outer frame, kind table, logical operation payload, response, or nested diagnostic grammar change advances the current version and appends a complete aggregate; it does not add an older reader. |
| Authenticated control-plane RPC payload binding | No independent marker. `write_authenticated_control_plane_rpc_payload()` prefixes the logical v18 request or response payload with the RPC kind encoded as a big-endian `u16`; the outer v18 frame repeats the same kind and the signed envelope binds the inner bytes. | Every authenticated control-plane request and response constructs this prefix before signing the envelope | After envelope decoding and authenticator verification, the reader rejects any inner/outer kind mismatch before returning the logical payload. | Recorded. Append-only fixtures retain `(control-plane RPC v14-v17, authentication envelope v1)` fingerprints as rejection-only evidence and pin current `(v18, v1)` request and response SHA-256 fingerprints `5261e9e25d892d569ab7a828ebd15c38995bcec3c618571c5022faab01c2573a` and `4495d60d3e3b5cc2bd733ff0b9e92c28af038c505b61fd8718e68d5a8a908ad5`. Validly re-signed kind mismatches remain rejected before dispatch or semantic response decoding. | The current outer RPC encoder uses V21 and the shared authentication envelope uses V2. This untagged subformat is bound to the outer RPC version; incompatible changes to that binding advance the outer version and append evidence. |
| Shared control-plane authentication envelope | Private fixed `CONTROL_PLANE_AUTH_MAGIC = ARGCPAUT` followed by big-endian `CONTROL_PLANE_AUTH_VERSION = 2`; the covered bytes contain length-prefixed cluster/credential identity, credential version, source principal, target, operation, optional issue/expiry/sequence fields, nonce, and payload, followed by a length-prefixed HMAC-SHA256 authenticator | `ControlPlaneScopedCredential::sign_envelope()` builds the canonical covered bytes and authenticates them with HMAC-SHA256; `ControlPlaneAuthEnvelope::encode_frame()` appends the authenticator. Control-plane RPC, Raft peer RPC, and storage-node RPC all use this owner codec. | `ControlPlaneAuthEnvelope::decode_frame_classified()` validates the complete fixed marker and version through private `ControlPlaneAuthEnvelopeFormatError` before decoding any identity, role, operation, replay, payload, or authenticator field. Consumers deliberately map an unsupported envelope version to `ControlPlaneAuthRejectionReason::UnsupportedVersion`, then authenticate accepted current-version covered bytes with HMAC-SHA256 before constructing a verified operation capability. | Recorded. Production-owned exhaustive tag registries cover every source-principal, target, service, and operation encoding. The 29-frame V2 catalogue pins exact covered bytes and HMACs, both storage-RPC message-kind forms, and absent/present arms of every optional field. The reader accepts service tag 7 in V2; all 27 frozen V1 envelopes are rejected before decoding the principal. Typed owner tests distinguish truncated markers, unknown magic, and unsupported versions. Correctly re-signed versions 0, 1, and 3 are rejected through the control-plane, Raft-peer, and storage-node server paths before credential lookup, replay evaluation, operation decoding, dispatch, response publication, or mutation; the authority/state and authentication metrics prove the no-dispatch boundary. | None for the current baseline. Any change to the marker, tag table, field order or width, optional-field grammar, nonce/payload carrier, covered-byte definition, HMAC-SHA256 algorithm, or authenticator encoding advances authentication-envelope version 2. Retain both catalogues append-only and add a new version-vector fixture; do not add an old-version reader. |

The control-plane RPC version governs the outer frame, its kind table, all logical
request/response payload codecs, and the duplicated kind binding inside authenticated payloads.
Authentication-envelope version 1 is authoritative for the complete canonical covered-byte
definition, shared identity, target, operation, replay-field and payload-carrier layout, and the
HMAC-SHA256 authenticator algorithm and encoding. A signing-domain or algorithm change advances
version 1 even when the replacement authenticator has the same length. Changing v17 payload
semantics does not silently change the shared envelope; changing any v1-covered definition or
authenticator rule advances version 1 and requires all three consuming protocols to reject the
old/new envelope before dispatch.

### Single-authority durable-artifact evidence inventory (2026-08-09)

Nested state V32/command V20 below are predecessor composites. Current journal
records contain state V36-derived chain seeds and commands V24, without changing
the independently versioned outer journal grammar. The earlier exact evidence
is retained.

The former combined single-authority durable-artifact row contains four self-describing artifacts,
the journal's length framing, and one untagged 32-byte binding shared across the identity,
initialization marker, authority-clock checkpoint, and journal records. The journal hash chain was
recorded separately above because its algorithm is a subformat of journal-record version 2.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Shared durable-journal header and frame stream | No independent marker. Private `DurableJournalFile` writes a caller-supplied magic/version, big-endian base offset and CRC64, then frames each owner record with a big-endian `u32` length and its bitwise complement. Both the single-authority journal and Raft WAL instantiate this codec with their own file magic/version 2. Raft restart artifact v6 additionally persists the WAL's logical replay offset. | `DurableJournalFile::ensure_file_header()`, append, replacement, and compaction are the common writers for both file families; Raft restart export copies the current logical WAL replay offset into its v6 artifact | `DurableJournalFile::decode_file_header_classified()` checks the complete configured header and reports private typed truncation, checksum, magic, and version failures before base-offset interpretation. Shared frame parsing then validates the length/complement pair and bounds before either owner decodes a record. Raft restore passes the v6 artifact's `wal_replay_offset` directly back into this shared reader. | Recorded. A 209-byte exact single-authority v2 file contains checkpoint and command frames. The current 714-byte Raft WAL file/frame-v2 aggregate has SHA-256 `f2e3cc5649c8fa830974fc4796e308a04c49c41419f3bd4c79695f0ff1cb52f9`; the exact frame-v1 predecessor has SHA-256 `f3dfc773aee8b2304ed3215cec1108730f4eb6cf17ba6246f562fcbe8e16e836`. The current restart pair seals a 236-byte v6 artifact at SHA-256 `1cafd30c2a443fc44a85399f664bc7c6de087b352ac4409bd9ccd36f3f2945e4` and a 112-byte compacted frame-v2 WAL at SHA-256 `93e59ed1fe3d5152075c2974b5ca291b4942c958fefe2fc62782eff760c58f29`; the fixed v5/frame-v1 predecessor pair remains at SHA-256 `85c3792be2c0d22886bd4774eb8ba55538e8951a229ce70e4a0473090a47a13d` and `8b4fb9ff0d05a667fe24a461aaf2f731cdc9b9933ae81a288372bf4ada1b3d62`. Existing behavioral tests cover append, replay, inspection without repair, torn-tail recovery, truncation, offsets, replacement, compaction, and corrupt first/interior framing. | None for the shared baseline. Any incompatible header-field, checksum, length-prefix, complement, torn-tail, or framing semantic change advances both `SINGLE_AUTHORITY_JOURNAL_FILE_VERSION = 2` and `CONTROL_PLANE_RAFT_WAL_FILE_VERSION = 2`. A change to logical base/replay/compaction-offset meaning also advances `CONTROL_PLANE_RAFT_RESTART_VERSION = 6`; no implicit translation is permitted. Retain current and predecessor fixtures append-only when advancing any member of that version vector. |
| Authority-clock durable-state binding | `CONTROL_PLANE_CLOCK_CHECKPOINT_BINDING_LEN = 32`; single-authority storage generates opaque random bytes, while Raft derives SHA-256 over `argmin-control-plane-clock-checkpoint-raft-v1\0`, cluster-name length as big-endian `u64`, cluster-name bytes, and node ID as big-endian `u64`. The 32-byte output carries no marker. | Single-authority identity creation originates one value; the initialization marker, every journal record, and any later clock checkpoint carry it unchanged. Raft recomputes its derived value for clock checkpoint v2. | Single-authority state open requires the durable identity, established initialization marker, and every journal record to agree before replay or publication. The separate clock-checkpoint reader compares any stored checkpoint with the expected binding, but process startup currently converts that binding failure to an absent checkpoint rather than blocking authority replay. Raft clock-checkpoint decode likewise compares the stored value before accepting clock continuity. A mismatch is reported as an identity error, not a version error. | Recorded. A fixed non-ASCII `test-clustér`/node-1 vector seals the exact SHA-256 result, including the NUL-terminated domain, big-endian `u64` UTF-8 byte length, cluster bytes, and big-endian `u64` node ID. A fixed `00..1f` single-authority binding is written through the production identity and initialization-marker writers and the production clock-checkpoint and journal-record encoders; all four current artifacts retain exactly the same 32 bytes at their versioned binding field. Existing tests reject wrong single-authority identities and wrong Raft cluster/node bindings, journal replay checks every record binding, and the capability remains opaque and redacted outside its owner. | Recorded. The 32-byte width and cross-artifact byte semantics are bound to all containing versions: identity v1, initialization marker v1, clock checkpoint v2, and journal record v2 must all advance if the common representation changes. A change to the Raft SHA-256 domain, field order, length encoding, or node encoding advances clock checkpoint v2. Retain both exact fixtures append-only when advancing any member of this version vector. |
| Authority-clock restart checkpoint | Private fixed `CONTROL_PLANE_CLOCK_CHECKPOINT_MAGIC = ARGCPCLK` followed by big-endian `CONTROL_PLANE_CLOCK_CHECKPOINT_VERSION = 2`, the 32-byte binding, generation, tagged optional timestamp high-water, wall/health times, and a trailing big-endian CRC64 | `ControlPlaneAuthorityClockRestartCheckpoint::encode()` is persisted atomically by the single-authority and Raft clock-checkpoint stores before clock continuity can be established | The fixed-length sidecar reader rejects size changes before allocation. The private classified decoder distinguishes truncation, unknown magic, and unsupported versions after checksum validation, then validates the expected binding, nonzero generation, option canonicality, and trailing structure before a restart clock consumes it. The storage-owned startup loader treats unknown magic and unsupported versions as hard errors while converting truncation, integrity, binding, and logical validation failures to absent continuity evidence. Standalone startup invokes it before authority open. Raft startup additionally retains its classified result in an authority-bound prepared capability before opening the durable authority; the host consumes that capability before monitor or listener publication and before membership, topology, restart-artifact, or outer-identity mutation. Any authority that is not locally leading at initial observation, whether fresh, restored, or joining, defers its initial-term decision until startup convergence, which then binds the actual leader term or closes the allowance for a follower. Public failures retain the existing `ControlPlaneError::AuthorityClockCheckpoint` rendering. | Exact v2 fixtures seal both absent and present timestamp arms, every integer width/order, and the CRC64. Typed direct fixtures cover missing/truncated marker and version, resealed bad magic, and correctly resealed versions 1 and 3. The storage-owned startup-policy fixture proves unknown magic and v1/v3 remain hard and byte-preserving, while truncation, checksum failure, and wrong binding become recoverable absence without changing the sidecar. Deterministic standalone process tests prove that recoverable invalid state with a committed timestamp remains non-serving and removes the sidecar, while state without a timestamp high-water establishes and retains it; the recoverable diagnostic reports only that restart continuity evidence is absent because serving remains a caller clock decision. A full prepared-Raft startup fixture places resealed bad magic and v1/v3 beside a current restart artifact and requests static outer-identity publication, then proves preparation fails before authority open or publisher invocation and leaves both artifacts byte-identical. Healthy fresh and valid-sidecar restart fixtures complete startup and then successfully perform clock-backed runtime-map reads; a separate restored non-leading clock fixture proves term binding remains pending until convergence. A complete standalone-process fixture places correctly resealed v1/v3 checkpoints beside valid initialized state and a recoverable torn journal tail, then proves startup fails with the exact version diagnostic while every durable artifact and the torn tail remain byte-identical and neither ordinary nor recovery listener is bound. Existing tests retain zero-generation, oversized-file, clock-divergence, health-regression, timestamp-high-water, and blocked-replacement coverage. | Recorded. Any incompatible field, option, integrity, or clock-continuity representation change advances checkpoint v2 and retains the exact current/old/new fixtures append-only. |
| Single-authority durable identity | Private fixed `CONTROL_PLANE_STATE_IDENTITY_MAGIC = ARGCPID\0` followed by big-endian `CONTROL_PLANE_STATE_IDENTITY_VERSION = 1`, the 32-byte binding, and a trailing big-endian CRC64 | `store_single_authority_clock_checkpoint_binding()` atomically publishes the identity before any state path can be initialized | The fixed-length sidecar reader reports truncation separately from oversized, I/O, or concurrent-growth failures. `load_single_authority_clock_checkpoint_binding_classified()` then verifies CRC64 before the exact magic and version and returns the opaque binding. Its private result distinguishes truncated, unknown-magic, and unsupported-version formats from integrity and I/O failures; the public storage error remains `ControlPlaneError::AuthorityClockCheckpoint`. Existing state without an identity fails closed before initialization. | A fixed v1 golden seals the exact magic, big-endian version, 32-byte binding, and CRC64 and decodes to the same opaque binding. Owner fixtures cover a missing file; marker/version truncation through both direct and file readers; oversized input; checksum failure; separately resealed bad magic; and correctly resealed versions 0 and 2 with exact typed outcomes. A complete standalone-process fixture starts with only a correctly resealed v0/v2 identity and the existing empty process lock, then proves the exact unsupported-version diagnostic, byte-identical durable directory, no snapshot/marker/journal/checkpoint creation or replacement, no ordinary or recovery listener binding, and no serving process. Existing tests retain missing-identity, interrupted identity-only initialization recovery, and sidecar durability failures. | Recorded. Any incompatible identity marker, version, binding width/position, integrity algorithm, or field layout advances identity v1 and retains this exact current/old/new evidence append-only. No older identity reader is added. |
| Single-authority initialization marker | Private fixed `SINGLE_AUTHORITY_INITIALIZED_MAGIC = ARGCPINI` followed by big-endian `SINGLE_AUTHORITY_INITIALIZED_VERSION = 1`, the same 32-byte binding, and a trailing big-endian CRC64 | `store_single_authority_initialized_binding()` atomically publishes the marker only after the initial snapshot and journal checkpoint anchor are durable | The fixed-length sidecar reader reports truncation and invalid length separately from I/O failures. `load_single_authority_initialized_binding_classified()` then verifies CRC64 before the exact magic and version and returns the opaque binding. Its private result distinguishes truncated, invalid-length, unknown-magic, and unsupported-version formats from integrity and I/O failures; startup compares the decoded binding with the durable identity before journal framing, replay, or repair. Public format failures retain sanitized `ControlPlaneError::CommandDecode` rendering. | A fixed v1 golden seals the exact magic, big-endian version, 32-byte binding, and CRC64 and decodes to the same opaque binding. Owner fixtures cover a missing file; marker/version truncation through both direct and file readers; oversized input through both the direct decoder and production file reader; checksum failure; separately resealed bad magic; and correctly resealed versions 0 and 2 with exact typed outcomes. A binding-mismatch authority-open fixture appends a recoverable torn journal tail and proves rejection preserves that tail plus the snapshot, identity, and marker byte-for-byte, locking precedence before replay repair. A complete standalone-process fixture starts from valid initialized state, installs a correctly resealed v0/v2 marker, and appends a recoverable torn journal tail, then proves the exact unsupported-version diagnostic, byte-identical durable directory and torn tail, no repair or replacement, no ordinary or recovery listener binding, and no serving process. Existing tests retain identity-only and interrupted initial snapshot/journal publication recovery, missing established checkpoint/journal state, and durable publication ordering. | Recorded. Any incompatible marker, version, binding width/position, integrity algorithm, or field layout advances initialization-marker v1 and retains this exact current/old/new evidence append-only. No older marker reader is added. |
| Single-authority journal file | Private `SINGLE_AUTHORITY_JOURNAL_FILE_MAGIC = ARGCPSJL` and `SINGLE_AUTHORITY_JOURNAL_FILE_VERSION = 2`, supplied to the shared durable-journal header/frame codec | The shared writer emits this owner's v2 header before the first `SingleAuthorityJournalRecord` and rewrites a current v2 file during compaction | Shared typed header/frame validation runs first with the single-authority magic/version; only then can record decoding and startup recovery proceed. A physically empty newly created file is valid only during incomplete first initialization, while an empty established journal fails closed. Public failure rendering remains `ControlPlaneError::CommandDecode`. The reader compares each wire `u32` frame length with the remaining byte count before converting it to `usize` or performing offset arithmetic, making incomplete-frame classification architecture-independent. | Recorded. The shared exact 209-byte v2 owner fixture contains checkpoint and command records with their length/complement prefixes. Owner tests distinguish typed truncated, checksum, magic, and versions 1/3 header failures; reject zero-length frames from both writer and reader; and pin a `u32::MAX` frame length with an incomplete payload as a recoverable torn tail at logical offset zero. A collision fixture places a correctly resealed unsupported record behind each correctly resealed v1/v3 file header and proves complete authority open returns the file-version failure first while leaving snapshot, identity, marker, and journal byte-identical. A complete standalone-process fixture starts from valid initialized state, installs a correctly resealed v1/v3 file header, and appends a recoverable torn tail, then proves the exact unsupported-version diagnostic, byte-identical durable directory and tail, no record replay, truncation, compaction, mutation, replacement, ordinary or recovery listener binding, or serving. Existing tests retain append ambiguity, recoverable torn initial creation, fail-closed torn established first records, torn-tail truncation after replay, missing/empty established journals, offsets, compaction, sync ordering, and restart replay. | Recorded. Any incompatible file magic/version, header field, base-offset, integrity, or shared frame-stream semantic change advances journal-file v2 and retains the exact current/old/new evidence append-only. The shared framing version dependencies remain recorded above; no older file reader is added. |
| Single-authority journal record | Private fixed `SINGLE_AUTHORITY_JOURNAL_RECORD_MAGIC = ARGCPSJR` followed by big-endian `SINGLE_AUTHORITY_JOURNAL_RECORD_VERSION = 2`, the 32-byte binding, previous/resulting chain digests, record-kind tag, command length, optional complete v20 command envelope, and trailing big-endian CRC64 | Initialization/checkpoint publication writes kind 1 anchors; command commit writes kind 2 records after computing the bound journal-chain transition. Compaction decodes and re-encodes retained commands into current v2 records. | `SingleAuthorityJournalRecord::decode_classified()` verifies CRC64 before classifying the exact magic and version, then validates binding, chain values, command length, kind, and current command-v20 decoding before publication. | Recorded. The current exact owner file seals one v2 checkpoint anchor and one v2 command record, including the binding, chain digests, kind tags, command length, inner v20 bytes, record CRC64, and outer frame prefixes. Complete v28/v15, v29/v16, v30/v17, and v31/v19 command records remain immutable rejection-only evidence. Existing owner and process tests retain marker/version, checksum, length, identity, chain, replay, compaction, and torn-tail coverage. | Recorded. Any incompatible record grammar or nested-command containment advances journal-record v2 and retains exact current/old/new evidence append-only. The chain algorithm remains bound to v2, while incompatible nested command changes advance command v20 independently. |

The shared durable-journal codec owns header/base-offset and frame-length semantics, but has no
independent serialized marker. Any incompatible change to it advances both single-authority
journal file version 2 and Raft WAL file version 2; changing the logical offset interpreted by the
Raft replay path also advances Raft restart artifact version 6. Journal-record version 2 separately
owns the single-authority record fields, record CRC64, bound hash-chain algorithm, and nesting of
complete command envelope v20. A change to record fields, record-kind semantics, record integrity,
or chain computation advances journal-record version 2. A nested command change still advances
command version 20 independently.

### Raft peer RPC evidence inventory (2026-08-09)

The former Raft peer RPC row combines an untagged transport record, a self-describing peer frame,
and untagged OpenRaft logical-value codecs shared with durable Raft artifacts. In production, the
transport record contains the shared authentication envelope v2, whose payload is the peer frame
v4. The peer frame does not contain the authentication envelope. The shared envelope remains in
its own inventory above and is not counted as a peer-specific format here.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Raft peer transport record | No in-record marker. `write_control_plane_raft_peer_transport_frame()` writes the nonzero contained-frame length as a big-endian `u32`, followed by the exact frame bytes. TLS peers additionally negotiate private ALPN `argmin-raft/1`; Unix peers have no separate transport negotiation. In authenticated production operation, the contained frame is authentication envelope v2, which in turn carries peer frame v4. | The Unix and TLS peer clients frame every signed request and read every signed response through the common transport writer; the storage-owned peer server uses the same writer after authentication, dispatch, checkpoint/publication admission, and response signing. | `read_control_plane_raft_peer_transport_frame_classified()` reads the four-byte length and reports private typed truncated-header, empty-frame, platform-length, oversized-frame, and truncated-payload failures. It rejects zero and over-limit lengths before reservation or payload read, reserves an admitted nonzero size, and only then reads exactly that many bytes. The public conversion preserves I/O retry semantics for transport truncation while retaining protocol failures for canonicality and bounds. Only after a complete record can authentication-envelope and peer-frame decoding begin. | Recorded. An exact `00 00 00 04 70 65 65 72` fixture seals the big-endian width, length meaning, and exact payload, while the writer rejects an empty payload. Owner fixtures distinguish missing and partial headers, zero length, over-limit length, and truncated payload through the classified production reader. An authenticated server fixture carries each malformed record to the production admission boundary and proves no authentication metric, OpenRaft state, checkpoint/publication event, or response changes. Existing Unix and TLS exchanges retain complete framed request/response, absolute-deadline, allocation-admission, response-loss, and required-ALPN coverage. | Recorded for the untagged transport record. Any incompatible prefix width, byte order, length meaning, empty-record rule, or multi-record semantic advances peer RPC v4 and the private Raft TLS ALPN profile rather than adding a fallback reader. The exact Raft ALPN current/old/new negotiation evidence remains tracked by the separate internal-TLS-protocol row; Unix remains an identical-binary protocol until explicit negotiation is designed. |
| Raft peer RPC frame and payloads | Private `CONTROL_PLANE_RAFT_PEER_RPC_MAGIC = ARGMINCPRAFTPEER`, followed by big-endian `CONTROL_PLANE_RAFT_PEER_RPC_VERSION = 4`, frame-kind tag, peer identity, request/response payload, and trailing big-endian CRC64 | Request, response, snapshot-request, and snapshot-response encoders write v4 before the transport signs the complete frame as the payload of authentication envelope v2. | The classified reader validates CRC64, magic, and exact version before identity, operation, payload, or OpenRaft dispatch. | Recorded. The exhaustive 2,402-byte v4 aggregate has SHA-256 `545b8dce4a167aa276609a3c67cb3a5b67baf8d552134c964a89a15ddbaa0826` and covers all frame, operation, response, identity, vote, membership, entry, and optional-field branches. The exact v3 aggregate at SHA-256 `40b998f30d8e86c27386fdc3574c706dfb5f5e189d4c5d0d4139a82253d2bd6a` and peer-v2 aggregates remain fixed rejection evidence. | Recorded for peer RPC v4. Nested command-v20 and snapshot-v1/state-v32 formats advance independently; no older peer reader is added. |
| Shared OpenRaft logical value encoding | No independent marker. Common big-endian helpers encode leader IDs, votes, log IDs, entries, memberships, snapshot metadata, and optional wrappers. Normal entries contain command-v20 envelopes; snapshot bytes contain replicated-snapshot-v1/state-v32 envelopes. | Peer request/response/snapshot writers, restart-artifact capture, and WAL-frame append call the applicable private helpers. | Each containing reader rejects its own outer version before using the shared logical decoders; no compatibility decoder remains. | Recorded. Exact peer-v4, restart-v6, and WAL-v2 aggregates seal every shared logical value and optional branch. Historical peer-v3, peer-v2, restart-v5, restart-v4, and WAL-v1 aggregates remain rejection evidence. | Incompatible shared logical changes advance every applicable containing format and retain append-only evidence. |

Peer RPC version 4 is authoritative for its frame magic, checksum, direction and operation tags,
identity layout, operation payloads, and the shared logical values as embedded in peer frames. The
authentication envelope independently authenticates the exact peer-frame bytes and binds the
cluster, principals, target, and operation; changing peer v4 does not silently advance shared
authentication-envelope v2. Conversely, changing the shared envelope requires the consumer-level
peer rejection evidence listed in that format's audit. Transport length framing is parsed before
either inner version, so its explicit peer-v4/ALPN binding is required even though no compatibility
window is supported.

### Raft restart and WAL evidence inventory (2026-08-09)

The former combined Raft restart/WAL row contains four self-describing formats. The restart
artifact and WAL file form one recovery pair through the restart artifact's logical WAL replay
offset. The sentinel is an independent durable existence/identity marker: it is published before
the first restart artifact and prevents a missing artifact from being mistaken for an empty
authority. WAL file v2 uses the shared durable-journal header and frame stream inventoried above;
each journal payload is independently framed and checksummed as WAL frame v2.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Raft restart artifact | Private `CONTROL_PLANE_RAFT_RESTART_MAGIC = ARGMINCPRAFT`, followed by big-endian `CONTROL_PLANE_RAFT_RESTART_VERSION = 6`, cluster identity, node ID, logical WAL replay offset, log-store state, state-machine state, and CRC64. State snapshots contain replicated-snapshot-v1 bytes. | Authority checkpoint capture validates and durably publishes a mutually consistent log-store/state-machine pair before WAL compaction. | The classified decoder validates CRC64 and the exact outer version before nested values; startup then validates identity, WAL replay, state, and topology before constructing the authority. | Recorded. The exhaustive 2,200-byte v6 aggregate has SHA-256 `f2bad0b00233933f316c405db8836c12749f69d8d6e2496d5c6e609100a72dc0` and seals empty, cached-snapshot, populated, and purged forms plus every optional branch. The exact v5 predecessor at SHA-256 `ce1313accdcd32f655e46b906fa561c1cd981b8034210d34a55547c6372131c5` and restart-v4 aggregates remain rejection evidence. Existing durability and restart tests retain replacement, identity, WAL suffix, compaction, and torn-tail coverage. | Recorded. Nested snapshot-v1/state-v32 and command-v20 advance independently; no older restart reader is added. |
| Raft restart sentinel | Private `CONTROL_PLANE_RAFT_RESTART_SENTINEL_MAGIC = ARGMINCPRAFTSEEN`, followed by big-endian `CONTROL_PLANE_RAFT_RESTART_SENTINEL_VERSION = 1`, length-prefixed cluster identity, node ID, and trailing big-endian CRC64 | Restart publication validates any existing sentinel, then atomically writes and parent-syncs v1 before encoding or replacing the restart artifact. The sentinel is deliberately not an artifact checksum or WAL identity; its stable existence records that absence of the main artifact is no longer an empty first start. | On existing-state startup, the restart artifact is decoded first and the sentinel is then loaded through the private classified decoder before WAL replay. If the artifact is missing, startup still loads and classifies the sentinel and fails closed instead of constructing empty state. Store likewise decodes and validates an existing sentinel before replacing either file. Private typed failures distinguish truncation, checksum mismatch, unknown magic, unsupported version, invalid cluster-name UTF-8, and trailing bytes; public rendering remains `ControlPlaneError::CommandDecode`. | Recorded. A fixed 50-byte v1 fixture seals the complete marker, big-endian version and length, cluster identity, node ID, and CRC64 and decodes through the production reader. Exact classified fixtures cover missing and partial marker/version bytes, a structurally truncated payload, checksum mismatch, correctly resealed malformed magic, versions 0/2, invalid UTF-8, and trailing bytes. Existing identity and missing-file cases remain pinned. Correctly resealed versions 0/2 are also exercised through public durable-authority startup both beside a valid current artifact and as the only established-state marker; startup returns before constructing an authority, and exact sentinel, artifact, and WAL bytes remain unchanged with no missing file created. | Recorded for sentinel v1. Any incompatible marker, field, checksum, canonicality, or durable existence/identity semantic advances v1 and retains the exact current plus old/new startup fixtures append-only. Restart v6 or WAL changes alone do not require changing this independent marker, and no fallback reader is added. |
| Raft WAL file | Private `CONTROL_PLANE_RAFT_WAL_FILE_MAGIC = ARGMINCPRAFTWALFILE` and `CONTROL_PLANE_RAFT_WAL_FILE_VERSION = 2`, supplied to `DurableJournalFile` with a big-endian base offset, header CRC64, and shared length/complement frame stream | The shared journal writer creates the v2 owner header before the first WAL frame, appends and syncs every record before the corresponding in-memory OpenRaft mutation is published, and rewrites a current v2 file during checkpoint compaction | `DurableJournalFile::read_frames_from()` accepts an absent or physically empty WAL only at replay offset zero. Otherwise its production typed header reader verifies header CRC64, magic, and version before offset interpretation or frame scanning. Shared framing validation then rejects malformed interior frames and identifies a recoverable torn final frame; only after every returned WAL frame is decoded successfully may replay truncate that torn tail. Live inspection uses a preserve policy and never repairs an in-flight tail. Public failure rendering remains `ControlPlaneError::CommandDecode`. | Recorded. The fixed 714-byte v2 owner file contains all five WAL record kinds and every shared length/complement prefix. Owner tests distinguish typed truncated, checksum, magic, and versions 1/3 header failures. Exact restart-v6/frame-v2 and predecessor restart-v5/frame-v1 compacted pairs seal offset semantics. Correctly header-resealed file versions 1/3 are additionally exercised through public durable-authority startup beside a valid current v6 artifact and sentinel. Existing replay tests retain coverage for missing/empty files, live mutation parity, logical offsets, checkpoint compaction, inspection without repair, torn-final-frame repair, corrupt first/interior lengths, identity mismatch, invalid record sequences, fsync/parent-sync ambiguity, poison behavior, and durable publication ordering. | Recorded for WAL file v2. Incompatible owner magic/header, shared journal framing, or file-level offset semantics advance v2 and retain the exact v2 plus old/new startup fixtures append-only. Changes to logical replay/compaction-offset meaning additionally advance restart v6. No fallback reader is added. |
| Raft WAL frame and records | Private `CONTROL_PLANE_RAFT_WAL_MAGIC = ARGMINCPRAFTWAL`, followed by big-endian `CONTROL_PLANE_RAFT_WAL_VERSION = 2`, length-prefixed cluster identity, node ID, record-kind/body, and trailing big-endian CRC64. One production macro defines the complete record-kind registry and its save-vote, append, save-committed, truncate-after, and purge tags; compiler-exhaustive mappings connect every logical record to that registry. Record bodies use the applicable shared OpenRaft logical codecs. | Every durable OpenRaft log-store mutation constructs a v2 identity-bound frame and appends it as one payload in WAL-file v2 before publishing the accepted mutation in memory | After the v2 journal reader validates file/header/framing, the private classified frame decoder verifies frame CRC64 before magic/version and distinguishes truncation, checksum mismatch, unknown magic, and unsupported version. It then decodes one record, rejects trailing bytes, and validates cluster/node identity before replay. A reader-owned truncation signal preserves typed truncation through nested logical-value reads without parsing rendered errors. All frames are decoded before the logical record sequence is applied to a fresh log-store artifact. Public rendering remains `ControlPlaneError::CommandDecode`; invalid replay sequences become storage I/O failures. | Recorded. The current 714-byte WAL-file-v2 aggregate has SHA-256 `f2e3cc5649c8fa830974fc4796e308a04c49c41419f3bd4c79695f0ff1cb52f9` and seals seven current v2 frames. The exact frame-v1 predecessor at SHA-256 `f3dfc773aee8b2304ed3215cec1108730f4eb6cf17ba6246f562fcbe8e16e836` and its compacted suffix remain fixed append-only rejection evidence. Exact-set assertions cover all five record kinds, every entry-payload kind, and both optional arms. Exact classified fixtures cover truncation, checksum, magic, versions 0/3, trailing bytes, and unknown record tags. | Recorded for WAL frame v2. Any incompatible marker, checksum, identity, record tag/body, or contained shared logical-value change advances v2 and retains the exact v1/v2 fixtures plus old/new restart evidence append-only. Shared journal framing remains owned by WAL file v2; changes to that outer record do not silently change frame v2. No fallback reader is added. |

Restart v6 owns the cluster/node identity, WAL replay-offset field, log-store/state-machine layout,
and its nesting of the shared OpenRaft logical values and replicated snapshot. WAL file v2 owns the
owner-specific header and shared journal framing, while WAL frame v2 independently owns frame
identity, record tags/bodies, and frame integrity. A WAL-record semantic change advances frame v2;
a shared logical-value change advances exactly the restart/peer/WAL containers listed in the
preceding audit. Sentinel v1 remains independent unless its own durable existence or identity
semantics change. None of these rules permits an older reader or default-version fallback.

### Encrypted checksum-metadata evidence inventory (2026-08-09)

Encrypted object checksums combine one checksum-owned logical tag table, one shared
`server-core` plaintext frame, and two independently selected sealing profiles. The storage-owned
SSE-C and SSE-S3 states carry only a nonce and bounded opaque ciphertext; `storage` cannot inspect
the authenticated plaintext during row, command, RPC, checkpoint, or restart validation. The
first semantic reader is therefore the key-aware `server-core` object-read path, not a storage
decoder.

| Format | Defining representation | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Shared checksum algorithm/type tags | One checksum-owned production definition assigns `ChecksumAlgorithm` tags 0 through 9 and `ChecksumType` tags 0 and 1, generates both complete `ALL` registries and the wire-tag encoders/decoders, and owns optional checksum type tag 255 for absent. The representation has no independent marker. | `server-core` and `storage` call only the checksum-owned methods when writing system-metadata v1, encrypted-checksum plaintext v1, PG schema-v10 multipart columns, metadata-command v13, and storage-RPC v33; the PG values also enter canonical-state v9 and metadata-checkpoint v7. | Each containing decoder invokes the corresponding checksum-owned wire-tag decoder only after its own outer version has been accepted. PG row decoding validates the integer columns, while canonical-state/checkpoint verification binds their raw values. | Recorded. The owner registry and exact fixtures pin every checksum tag. Storage fixtures bind representative tags to the current v10/v13/v33/v9/v7 vector, while the prior v9/v12/v28/v8/v6, v9/v11/v27/v8/v6, v7/v9/v25/v6/v4, v7/v9/v24/v6/v4, v7/v9/v23/v6/v4, and v6/v8/v22/v5/v3 vectors plus checkpoint-v2 aggregate remain immutable evidence. | Any incompatible checksum-tag change advances every current containing format. The stream-incarnation authority slice changed those containers without changing checksum tag bytes. |
| Encrypted checksum-metadata plaintext | Private `CHECKSUM_METADATA_VERSION = 1`, followed by checksum-owned algorithm tag, checksum-type tag or 255, big-endian `u16` UTF-8 value length, and the exact value bytes. Absence is represented outside the frame by empty ciphertext. | `encrypt_checksum_with_dek()` calls `encode_checksum_metadata()` only for a present logical checksum, then seals those bytes under the selected profile. The encoder bounds the value to 65,514 bytes so the five-byte plaintext header plus sixteen-byte GCM tag fit the outer `u16` ciphertext carrier. `Coordinator::prepare_unsealed_stored_system_metadata()` removes the cleartext checksum from system metadata; the terminal writer then attaches its subject-sealed form to the committed object-encryption state. | `decrypt_checksum_with_dek()` first authenticates/decrypts the selected profile, then the private typed decoder distinguishes truncated, unsupported-version, invalid-algorithm-tag, invalid-type-tag, invalid-length, and invalid-UTF-8 input. The public mapping is one redacted `ServerError::InternalError`. | Recorded. The exact v1 corpus, malformed matrix, redacted mapping, and size boundary remain pinned. Correctly formed inner versions 0/2 in current SSE-C v7 and SSE-S3 v5 carriers are rejected through key-aware production readers. The ciphertext is independently bound either to the provisional key-binding profile or to the exact V2 checksum-purpose subject selected by the outer key-binding tag. | An incompatible plaintext layout advances plaintext v1, both outer encryption-state versions, and every recorded outer container. |
| SSE-C checksum-sealing profile | AES-256-GCM with a 12-byte random nonce and 16-byte authentication tag. `ProvisionalV1` uses AAD `argmin:sse-c:checksum:v1`; `ObjectSubjectV2` uses the canonical V2 checksum-purpose subject. Outer SSE-C state v7 selects the binding explicitly. | Buffered Direct PUT, the shared streamed-object finalizer for promoted PutObject, POST Object, and large CopyObject, and CompleteMultipartUpload with repeated customer-key headers generate fresh wrap/checksum nonces, rewrap the same DEK under the V2 wrap-purpose subject, and reseal checksum metadata under the V2 checksum-purpose subject. Multipart upload and part state remains provisional until terminal completion. Headerless CompleteMultipartUpload without checksum metadata retains only the byte-for-byte exact provisional upload state because AWS does not require the customer key and the server cannot unwrap the DEK. Empty checksum state remains the canonical zero nonce plus empty ciphertext. | Provisional readers accept only provisional key-binding state. Subject-authorized readers require the exact storage-minted object subject for committed state, validate its complete encryption binding, unwrap the DEK under its wrap-purpose subject, decrypt subject-bound payload segments, and authenticate checksum metadata under its checksum-purpose subject. | Recorded. Former v6 and earlier exact state/carrier evidence remains immutable. Current v7 exact bytes, malformed binding/codec tags, pre-rewrap payload encryption followed by committed-state decryption, exact-subject success, crossed-subject failure, subjectless committed-read failure, and one-way transition are pinned. Production Direct PUT, streamed PutObject, re-encrypting CopyObject, and multipart-completion SSE-C canaries exercise committed payload and checksum reads; a separate canary pins the headerless provisional exception. | Every customer-key-authorized terminal path selects the committed subject. Generic recovery must accept only the exact provisional SSE-C upload state for the headerless/no-checksum exception and reject every other provisional terminal command. Eliminating the exception requires a separately versioned durable precomputed terminal wrap. |
| SSE-S3 checksum-sealing profile | AES-256-GCM with a 12-byte random nonce and 16-byte authentication tag. `ProvisionalV1` uses AAD `argmin:sse-s3:checksum:v1`; `ObjectSubjectV2` uses the canonical V2 checksum-purpose subject. Outer SSE-S3 state v5 selects the binding explicitly. | Buffered Direct PUT, the shared streamed-object finalizer for promoted PutObject, POST Object, and large CopyObject, and CompleteMultipartUpload retain the selected wrapping key, generate fresh wrap/checksum nonces, rewrap the same DEK under the V2 wrap-purpose subject, and reseal checksum metadata under the V2 checksum-purpose subject. Multipart upload and part state remains provisional until terminal completion. | Provisional readers accept only provisional key-binding state. Subject-authorized readers resolve the retained wrapping key and require the exact storage-minted object subject for committed state before DEK unwrap, subject-bound payload decryption, or checksum exposure. | Recorded. Former v4 and earlier exact state/carrier evidence remains immutable. Current v5 exact bytes, malformed binding/codec tags, pre-rewrap payload encryption followed by committed-state decryption, exact-subject success, crossed-subject failure, subjectless committed-read failure, and one-way transition are pinned. Production Direct PUT, socket-level promoted PUT/POST, re-encrypting CopyObject, multipart completion, and Head/Get/listing/Copy-source canaries exercise committed state. | Every production standard-object terminal path selects the committed subject; generic recovery rejection of provisional terminal commands remains required. |

The checksum tag table is a `checksum`-owned shared nested representation, not an accidental
property of Rust enum declaration order. All containing codecs now use the owner-controlled
conversion methods, while every listed containing version remains bound to those numeric values. Plaintext
checksum framing has its own version inside the authenticated ciphertext, while the repository's
coordinated nested-format rule also advances both outer encryption-state families for an
incompatible plaintext change. The sealing profiles cannot select a replacement algorithm or AAD
before decrypting the payload, so a profile-only change advances the applicable outer
encryption-state version. Rejecting noncanonical absent carriers while retaining the writer's
existing zero/empty representation is explicitly not such a change and preserves the current
versions. No rule introduces a fallback decrypter or accepts an older plaintext frame.

### Tag and ACL inner-carrier design decision (2026-08-09)

The current durable tag representation is also the AWS response XML, and the current ACL
representation is an unframed line grammar. Although both parsers are exact and owner-local, their
versions are implicit in five storage-owned containers. Permanent outer-only binding would make
those storage versions stand in for `s3-types` representation ownership and would keep tag
persistence coupled to HTTP response serialization. The selected design is therefore an explicit
private inner frame for each logical family.

| Family | Selected target frame | Owner and logical invariant | First rejecting reader |
| --- | --- | --- | --- |
| Object and bucket tags | Exact ASCII header `ARGMIN-TAGSET/1\n`, followed by an owner-private canonical tag XML payload. Object and bucket tags share identical frame bytes for the same ordered logical tags; storage still applies the typed 10-tag or 50-tag cardinality before construction and during decode. The empty tag set contains the complete header and canonical empty payload. | `s3-types` owns the private magic/version, durable payload writer/parser, tag grammar, order, and duplicate/cardinality validation. HTTP continues to serialize the logical `TagSet` as AWS XML through a distinct response path; storage production code may no longer persist `TagSet::to_xml()` output directly. | The owner reader recognizes the fixed `ARGMIN-TAGSET/` magic, then parses one nonempty, overflow-checked canonical decimal version token terminated by exactly one newline. Missing delimiters, empty/nondigit/overflow tokens, and leading zeroes return a typed malformed-or-noncanonical-version result; a canonical decimal other than 1 returns typed unsupported-version. Both occur before XML parsing or logical construction. The reader then requires the exact owner-private canonical payload and no trailing bytes. |
| ACL grants | Exact ASCII header `ARGMIN-ACL-GRANTS/1\n`, followed by the existing owner-private canonical grant-line payload. The empty ACL is the header with an empty payload rather than an empty durable string. | `s3-types` owns the private magic/version, grantee and permission tags, canonical sorting/deduplication, canonical-user spelling, and exact payload parser. HTTP and `server-core` continue to use only logical `AclGrants`. | The owner reader recognizes the fixed `ARGMIN-ACL-GRANTS/` magic, then applies the same nonempty, overflow-checked canonical-decimal and exact-newline grammar. Missing delimiters, empty/nondigit/overflow tokens, and leading zeroes return typed malformed-or-noncanonical-version; a canonical decimal other than 1 returns typed unsupported-version. Both occur before parsing any grant. The reader then requires the exact canonical payload and no alternate line endings, reordering, duplication, normalization, or trailing bytes. |

The target remains a text frame deliberately: it preserves the existing SQLite `TEXT` columns and
generic bucket-subresource body without a new dependency or a mixed SQLite storage class. The
header separates durable bytes from AWS response XML and supplies an owner-readable version; the
payload remains human-inspectable and reuses the already proven logical validation. A later binary
carrier would be an incompatible inner version rather than an unmarked rewrite.

Ownership and API requirements:

- Replace the unframed public codec methods with opaque `s3-types` stored-tag and stored-ACL
  carriers. Their version constants, header parser, and payload codecs remain private to the owner.
- Storage's object and bucket tag carriers wrap the owner carrier plus its logical projection.
  Storage persists/transmits only the framed text and never interprets the header or payload.
  ACL-bearing storage paths likewise convert through the owner carrier at every row, command, RPC,
  digest, and checkpoint boundary.
- The boundary checker allows durable-carrier byte access only in `s3-types` owner code/tests and
  the `storage` persistence boundary, rejecting it in every other crate. It rejects
  `TagSet::to_xml()` in storage production persistence paths, rejects the removed unframed ACL/tag
  codec methods, and rejects making the owner marker/version public. Negative fixtures cover
  qualified, method-call, multiline-impl, and conversion-trait bypasses.
- Cross-crate tests construct logical `TagSet` or `AclGrants` values. Exact frame and impossible
  representation tests remain in `s3-types`; storage tests inject malformed frames only through
  owner-local row/command/RPC/checkpoint facilities.

The first framing change alters every current persisted and transmitted value even though the
SQLite column types and outer field shapes remain text. Tags and ACLs were implemented together so
their shared container versions advanced once, not in successive baseline changes:

- PG SQLite schema version 1 advances to 2.
- Applied metadata-command encoding 6 advances to 7.
- Storage-node RPC frame encoding 16 advances to 17.
- Canonical metadata-state encoding 4 advances to 5.
- Metadata-checkpoint encoding 1 advances to the self-describing `ARGMCPKT` frame version 2, and
  the independent log-hash/state-digest carriers plus their exact one-time direct container
  versions advance as listed in the selected proof-carrier decision above.

The metadata-checkpoint and canonical-state carrier gate is complete and the coordinated
implementation updated the proof carriers, checkpoint frame, tag/ACL carriers, direct containers,
writers, and first readers atomically. Because upgrades are unsupported, unframed XML/grant
strings and inner versions 0 or 2 are corruption—not legacy inputs—and no migration or fallback
parser exists.

Implemented evidence for the coordinated slice:

- Owner exact-byte goldens for empty and representative v1 frames, every ACL grantee/permission,
  ordered Unicode tags and escaping, and both tag cardinality profiles.
- Typed missing/truncated/unknown-magic/malformed-or-noncanonical-version/unsupported-version/
  malformed-payload/noncanonical-payload fixtures. For both frames, the version-token matrix
  includes a missing newline delimiter, empty token, `/x\n`, `/01\n`, numeric overflow, and a
  noncanonical line ending, all rejected before payload parsing. Canonical versions 0 and 2 carry
  otherwise valid payloads and reach the distinct unsupported-version result.
- Owner round trips plus storage row, applied-command, direct RPC, canonical-digest, runtime-config,
  control-plane, and route-digest fixtures reject unsupported inner versions. Correctly resealed
  checkpoint versions 1 and 3 are rejected directly, through persisted catalogue selection, and
  through an authenticated install request before destination mutation.
- Read-after-write tests for objects, multipart uploads, buckets, and bucket tagging, plus unchanged
  AWS-facing tag XML and ACL response tests proving the durable split does not alter S3 behavior.
- Exact current fixtures pin every newly advanced outer format and immediately older/newer versions
  at each authoritative reader. Broader pre-existing outer-format evidence gaps were tracked on
  their owner rows and are now recorded; closing them did not reopen an old coordinated
  representation.

After the initial coordinated advancement, the inner frame is authoritative for tag/ACL payload
syntax. A later inner-only payload change need not advance PG, command, or RPC versions when their
opaque length-prefixed text field grammar is unchanged. If equivalent logical state produces a
different canonical digest, it advances the inner `CanonicalStateDigest` version; route and
identity digest values then change because their stable v3 grammar hashes that inner version, but
their outer versions do not advance. Changing a containing field shape, SQLite storage class, or
outer validation order still advances that containing format. This rule prevents both redundant
version coupling and silent digest drift.

### Static manifest and outer-identity evidence inventory (2026-08-09)

The former combined static-cluster row contains six independently changeable boundaries. The
manifest is operator-authored semantic TOML rather than a canonical byte stream. Its three derived
digests use one private canonical field encoder: each field is a big-endian `u16` tag, a big-endian
`u64` byte length, and the exact value bytes; collections start with a big-endian `u32` item count
and frame each item with a big-endian `u16` item version and `u64` length. Each digest includes its
own v1 domain as a tagged field and renders SHA-256 as 64 lowercase hexadecimal characters. The two
outer identities then durably bind the topology and selected-process digests to storage or
control-plane state.

| Format | Current writer / derivation | First rejection or comparison point | Current evidence | Required evidence and decision |
| --- | --- | --- | --- | --- |
| Static cluster manifest schema | There is no production serializer. Operators, committed guide examples, and deployment tooling supply a required TOML `schema_version = 1` plus the complete v1 body. | After the 4 MiB file/input bound and UTF-8 check, `preflight_static_cluster_manifest_schema()` parses only TOML structure and the root marker. Its owner-private result distinguishes missing, malformed, and unsupported schema versions from other TOML syntax failures. Only schema 1 proceeds to `StaticClusterManifestInput` deserialization and semantic validation. The runtime loader completes this structural parse before selected-host filesystem checks, material resolution, endpoint construction, or returning a configuration from which listeners, state locks, identity publication, and durable initialization can begin. | Recorded. Typed owner tests cover missing; duplicate through bare, basic-quoted, escaped basic-quoted, and literal-quoted spellings; negative, float, string, boolean, and out-of-`u32` values; and unsupported versions 0/2. Duplicate classification decodes the parser-identified key with the TOML parser rather than comparing its source spelling. Old/new markers crossed with an absent body, an invalid v1 enum, and an unknown v1 field still return the unsupported-schema result, while schema 1 reaches ordinary body validation. Full current-shaped versions 0/2 fail at the runtime-loader boundary without invoking selected-host filesystem validation or environment/material resolution. A complete subprocess startup fixture uses current-shaped replicated manifests with versions 0/2 and proves the process exits with the schema result while the selected state and material trees remain absent, before listener or durable-state setup. The committed guide example and every owner test manifest generator are asserted to emit and pass the schema-1 preflight. TOML order, quoting, and whitespace remain intentionally noncanonical, so no exact-byte fixture applies. | Recorded for schema 1. Any incompatible semantic field set or interpretation advances the manifest schema and retains this marker/precedence evidence append-only. Topology/process digest and outer-identity advances follow their separate dependency rules below; no old-schema deserializer or default-version fallback is added. |
| Static topology identity digest | `topology_identity_canonical_bytes()` writes the v1 topology domain, manifest schema, cluster generation, topology-affecting deployment/storage/Raft fields, canonical collections, storage-owned initial PG acting sets, and canonical Raft peer endpoints. `topology_digest()` hashes those exact bytes with SHA-256 and renders lowercase hexadecimal. | There is no digest reader or embedded version. The 64-character result becomes the topology authority for static initial topology, storage/control-plane authentication, the Raft cluster identity, and both outer identity files. Consumers compare the exact digest as logical identity. | Recorded. Fixed standalone and replicated output vectors seal the aggregate current encoder. Collection reordering and a field-sensitivity matrix pin important included and excluded fields. A compact one-process/one-node fixture pins every byte of the production pre-hash stream and digest `990380dfc3ea9351149d81bf1886d2921fe140ef4a56b9083ca1ee9e63e63a8b`. That exact result is supplied to storage's production certified-topology constructor and observed from its retained certificate, then embedded in byte-exact static storage identity v1 and static control-plane identity v2 fixtures for both control-plane establishment flags. | Recorded for topology digest v1. Any incompatible field set, tag, integer width, collection framing, hash algorithm, or domain change advances the topology domain and manifest schema together. It also advances storage identity v1 and control-plane identity v2 so old durable state reaches a typed outer-version rejection rather than masquerading as a different current topology. No storage RPC, control-plane RPC, or control-plane logical-state version advances merely because the logical topology identity value changes while their field grammar remains unchanged. |
| Static process identity digest | `process_identity_canonical_bytes()` writes the v1 process domain, topology digest, selected process/host/kind, and the selected process's canonical authority and storage-node records. `process_identity_digest()` hashes those exact bytes with SHA-256 and renders lowercase hexadecimal. | There is no digest reader or embedded version. The result is compared as a logical field in both outer identity formats. | Recorded. The standalone and replicated aggregate vectors, process selection, collection ordering, and included/excluded-field tests remain. The compact fixture pins the complete production pre-hash stream, including its exact topology-digest input, and digest `a91507daf79156b816e0bc0be3f762aa44ca8a69dc06be24e4c9fc5cf0052538`. The same result is embedded in the byte-exact storage identity and both established-state control-plane identity fixtures rather than being reconstructed by either consumer. | Recorded for process identity digest v1. Any incompatible process field set, tag, canonical framing, hash algorithm, or domain change advances the process domain and manifest schema, plus both outer identity versions. A topology-digest advance necessarily advances this digest because the topology result is an input. |
| Static full-config fingerprint | `full_config_fingerprint()` hashes the v1 full-config domain, manifest schema, and canonicalized complete configuration, including local paths, material references, credential rotation fields, and transport tuning. `FULL_CONFIG_FINGERPRINT_VERSION = 1` names the same diagnostic contract version. | The digest is not persisted or compared during startup. `validate` publishes `full_config_fingerprint_version=1` immediately before the corresponding `full_config_fingerprint=` value. | Recorded. Fixed standalone and replicated vectors, order independence, and included/excluded-field tests pin current behavior. The conspicuously named bump regression pins the private v1 domain, reported version, both digest vectors, and the exact complete standalone `validate` success line through the formatter used by the command. | Recorded for fingerprint v1. Any incompatible field set, canonical framing, hash algorithm, or domain change advances both the private domain and reported version. It advances no durable outer format unless the same encoder change also affects topology or process identity. Retain the version-indexed digest and command-output fixtures append-only. |
| Static storage identity and initialization marker | `StaticStorageIdentity::encode()` writes `ARGSSID\0`, big-endian version 1, topology generation, storage-node ID, and four big-endian-`u16`-length-prefixed UTF-8 strings. The same bytes are atomically published as the initialization marker and final identity and are stored as the opaque `pg_durable_identity.identity_bytes` value in every initialized PG. | Initialization and startup open the file with nonblocking/no-follow semantics, require a regular file within 1,024 bytes, and then use the private typed decoder. It checks the complete magic and version before remaining fields and exact exhaustion, distinguishing truncation, unknown magic, unsupported version, invalid UTF-8 field data, and trailing bytes. Initialization retains the validated marker descriptor and bytes through `sync_all()`, rewinds and rereads that same descriptor under the original bound, requires byte equality, and verifies that the pathname still names the same regular-file device/inode before PG initialization. The decoded logical identity is compared with the current manifest before PG initialization or inspection; storage subsequently compares the complete opaque bytes with every PG. Public callers retain the bounded owner-rendered message. | Recorded. The owner-local conspicuously named v1 golden pins and independently decodes the exact bytes already embedded by the static-digest composite fixture. The malformed corpus covers missing/truncated magic, truncated version, bad magic, versions 0/2 before body parsing, truncated length and payload, invalid UTF-8, and trailing data. A valid identity exactly at 1,024 bytes is read successfully, 1,025 bytes is rejected, and a FIFO is rejected as non-regular without blocking. Versions 0/2 in an initialization marker are rejected before PG creation or identity publication, while the same versions in a completed identity beside valid PG state are rejected before PG inspection; complete recursive snapshots prove neither path replaces, removes, creates, or mutates durable state. Deterministic post-validation hooks replace the marker pathname with either a different regular file or FIFO and rewrite the same inode to a validly framed unsupported version. All three are rejected without reopening or blocking and before PG or identity publication. Existing initialization, interrupted-marker recovery, identity mismatch, PG-set mismatch, and publication-durability coverage remains. | Recorded for storage identity v1. Any incompatible marker, integer width, string framing, field order, or field interpretation advances v1 once for the marker, final file, and opaque PG value, retaining the exact v1 and old/new no-mutation fixtures append-only. The self-describing owner format means the PG schema need not advance solely because these bytes change. No fallback reader is added. |
| Static control-plane outer identity | `StaticControlPlaneIdentity::encode()` writes `ARGSCPID`, big-endian version 2, topology generation, Raft node ID, one established flag byte, the same four length-prefixed UTF-8 fields, then 64 lowercase hexadecimal SHA-256 characters covering the preceding body. Initialization publishes `established = false`; successful durable Raft establishment replaces it with the same identity and `established = true`. | The bounded-file reader opens with nonblocking/no-follow semantics, requires a regular file no larger than 1,024 bytes, verifies the trailing digest before magic/version, then decodes all fields and exact exhaustion. Private typed results distinguish truncated digest or fields, integrity failure, unknown magic, unsupported version, invalid established flag, invalid UTF-8, and trailing data; owner-specific bounded messages cross the process boundary. Initialization, establishment, and the production Raft startup gate compare the result with the current manifest and node before opening or certifying durable Raft state. | Recorded. A conspicuously named fixture pins and independently decodes exact v2 bytes for both established states. The malformed corpus covers missing/truncated digest, invalid digest, truncated and resealed bad magic, truncated version, correctly resealed versions 1/3 before body parsing, invalid flag, truncated length/payload, invalid UTF-8, and trailing data. A valid identity exactly at 1,024 bytes is read successfully, 1,025 bytes is rejected, and a FIFO is rejected as non-regular without blocking. Correctly resealed versions 1/3 are rejected from initialization and establishment without changing recursive state snapshots. A production-startup-gate regression places each version beside a valid current restart artifact and sentinel, then proves the complete directory remains byte-identical before authority opening, checkpointing, WAL/state publication, identity replacement, cleanup, listener binding, or serving. Existing digest coverage, identity mismatch, interrupted publication, establishment ordering, relocation, and persistence-failure tests remain. | Recorded for control-plane identity v2. Any incompatible marker, integrity algorithm, integer width, string framing, field order, flag meaning, or field interpretation advances v2 and retains the exact established/unestablished fixtures plus old/new lifecycle rejection evidence append-only. A topology/process digest change advances this version in the same coordinated slice. No fallback reader is added. |

The canonical field encoder is shared implementation but not an independently readable format.
Changing its framing advances all three digest domains and manifest schema 1. Because topology then
changes, both identity versions advance too. A full-config-only field-selection change advances
only its domain and reported diagnostic version. A field-layout change confined to one outer
identity advances only that identity version. There are no fallback readers: unsupported manifest
or identity versions fail closed, and operators must initialize fresh state with the current
binary.

The evidence audit proceeded in this bounded order after ownership containment completed:

1. **Complete:** storage-node TLS, topology, physical payload, maintenance workflow, control-plane
   admin, and implementation-error containment are complete and boundary-checked.
2. **Complete:** each `storage` family above has one line per independently changeable
   format, recording its defining constant, writer, first rejecting reader, exact-current fixture,
   and unsupported-version fixtures. The metadata-command and metadata-checkpoint/canonical-state
   families, storage-node RPC/authentication, control-plane logical state/command/snapshot,
   single-authority journal hash-chain binding and durable artifacts, control-plane RPC/shared
   authentication, Raft peer transport/RPC/shared logical values, and Raft restart/sentinel/WAL
   artifacts, route identities, and internal TLS protocols are recorded above.
3. **Complete:** do the same for the remaining `server-core`, `argmin-s3`, and `auth` rows, without
   exposing private constants or codecs to cross-crate tests. The shared checksum-tag and encrypted
   checksum-metadata families and the static-manifest/digest/identity family are recorded above;
   the temporary-credential envelope was already recorded by its owner.
4. **Complete:** the two `s3-types`-owned tag/ACL text frames and the independent
   checkpoint/log-hash/state-digest carriers are implemented with their one-time coordinated
   downstream advances and repository boundary enforcement.
5. **Complete:** the atomic checkpoint/proof/tag/ACL baseline and every subsequent owner-specific
   row were reviewed and verified. Future format work remains owner-bounded, retains the frozen
   evidence append-only, and must not add a fallback reader before the upgrade plan defines
   compatibility.

### Stream-Creation RPC Evidence Before Cleanup Ownership Changes

`crates/storage/src/storage_rpc/testdata/stream_creation_rpc_v27_command_v11_sse_s3_v5.hex`
retains 35 exact complete frames for the former v27 stream-creation/matching grammar.
Its SHA-256 is
`9ae72c95f79a464e1711ad0a645b508ecc4609b1cf9c376289226221ad24dd58`.
At capture, owner-local writer and independent literal-reader tests covered
PUT/UploadPart, optional expected commands and cleanup deadlines, creation
preconditions and reservation booleans, current-object alternatives, command-build
outcomes, match booleans and error envelopes. All 35 unchanged frames are now
rejection evidence. These are metadata-only specimens.

The expected command inside a match request is a **raw RPC carrier**: its layout
was owned by RPC v27, not the metadata-command envelope version. Build responses
instead included a self-describing v11 command. The generation-ownership change
advances both containing grammars below and retains these exact frames
unchanged as historical evidence. This targeted corpus supplements, rather than
replaces, the existing frame, nested-encryption and metadata-command specimens.

### Atomic Stream-Creation Format Vector (2026-10-29)

Metadata-command **v12** adds `CreateStreamUploadCommand.payload_generation`;
storage-RPC **v28** adds the same field to raw expected creation commands and
removes the obsolete pre-existing-generation-reservation boolean from PUT
preconditions. RPC authentication binding remains v2 because its opaque inner
frame retains its own version. SQLite schema v9, canonical state v8, checkpoint
v6 and SSE-C/SSE-S3 v7/v5 grammars are unchanged: reservation and session rows now
commit atomically using their existing layouts. No production predecessor reader
or migration is added.

The new, independently decoded literal corpora are:

- [`metadata_command_v12_sse_s3_v5_object_corpus.hex`](../crates/storage/src/metadata_command_v12_sse_s3_v5_object_corpus.hex):
  30 command specimens; SHA-256
  `83dc955bc83ed95d87a39715a1c7745a751aef78f8e0f357945d096049a5fb69`.
- [`stream_creation_rpc_v28_command_v12_sse_s3_v5.hex`](../crates/storage/src/storage_rpc/testdata/stream_creation_rpc_v28_command_v12_sse_s3_v5.hex):
  27 frames; SHA-256
  `8f5927e19e87ddac5e8ecb417ef43d7f5c0852612f877b34ce03765b40db46a7`.
  The eight removed alternatives were duplicate PUT preconditions differing only
  in the retired reservation boolean; the new expected commands pin the selected
  generation independently of the session fields.

All previous literal files and checksum constants remain unchanged. Both command
decoders reject v11 and all 35 prior stream-creation frames reject v27. Existing
frame, binding, pending-slot and checksum/encryption composites append current
evidence beside their predecessors. The match-request cap adds eight bytes to its
previous carrier budget; build-request preconditions shrink by one byte and keep
their existing cap. Exact-at-cap/one-byte-over framed admission tests pin both.
Build responses retain the existing bounded, self-describing command carrier.

### Checkpoint Evidence Before Cleanup Ownership Changes

[`checkpoint_v6_canonical_v8_pg_v9_sse_s3_v5.hex`](../crates/storage/src/pg_store/testdata/checkpoint_v6_canonical_v8_pg_v9_sse_s3_v5.hex)
preserves the complete current checkpoint specimen from the unchanged writer at
`144ba8ac4e683642bdf3f0d64754f5b1219454ca`, before retained owner/window tables are
introduced. Its version vector is checkpoint **6**, canonical state **8**, PG
schema **9**, nested SSE-S3 **5**. The original evidence remains unchanged:

- decoded length: **7,760 bytes**;
- decoded SHA-256: `ecd3abb5de9f324640ced63f47dbebfca63641e5b72e74a375c79e29512f7eda`;
- canonical state digest: `4699376559631902336`;
- checkpoint CRC64: `2653891692263939273`.

The current writer compares exact bytes. Independent tests decode and verify the
literal fixture, compare its table membership with the production registry, then
install and reopen it through the storage checkpoint path with exact materialized
table blocks and encoding. This metadata-only representative includes a populated
multipart-upload row and the complete table catalogue; it does not claim populated
coverage of every table or branch, or decryptable payload evidence.

On the upcoming state-membership/version advance, retain this literal specimen
unchanged and assert its exact unsupported-version rejection. Append new
version-vector evidence instead of reconstructing this predecessor using changed
Rust structs. Existing historical hash tuples and the schema-9 catalogue remain
unchanged; this evidence-only slice advances no production format.

## Baseline Closeout Audit (2026-08-22)

The completed matrix was re-audited against every production format/version constant and its
first rejecting reader. Every self-describing format requires its exact current marker and
version before payload interpretation, allocation owned by the nested format, replay, dispatch,
mutation, repair, replacement, listener publication, or serving, according to the boundary's
recorded evidence. Untagged nested representations are named in the dependency ledger and are
sealed by exact fixtures for every containing version rather than being accepted through an
implicit reader version. The three internal TLS protocol identifiers are likewise exact,
owner-private negotiated versions rather than fallback ALPN alternatives.

The source audit found no production parser for an older durable, wire, identity, credential, or
configuration representation and no missing-version default. The remaining code and terminology
that can resemble compatibility is outside that category:

- SQLite `user_version = 0` is accepted only for a database with no user schema objects and is the
  fresh-database creation state; any nonempty unversioned database is rejected unchanged.
- Current journal recovery accepts only a missing/empty initial file or a bounded torn final frame
  after current headers and complete preceding records have been validated.
- Metadata checkpoint reconstruction, endpoint fallback, and retry/failover paths select among
  current representations and authorities; they do not decode an older format.
- AWS lifecycle, region, policy, and signature behavior described as `legacy` remains current S3
  compatibility behavior and is unrelated to internal upgrade compatibility.
- Session-token key rotation accepts multiple current-format tokens sealed by configured keys; it
  does not accept another token-envelope version.

The exact-current baseline audit is complete. Until the separate upgrade plan is deliberately
started, an incompatible format change must advance its owner version and affected
containing-version vector at a commit boundary,
preserve the prior exact evidence append-only, and continue rejecting the prior version. It must
not introduce a compatibility decoder, migration, or default-version path.

The baseline remains complete only while every row is `Recorded`, no representation relies on an
implicit version assumption, and the audit finds no older-version parser, default-version fallback,
or mutation before version rejection.
