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

## Historical handoff inspection

Storage RPC advances from **43** to **44**. Message kind 179,
`MetadataCommandPendingMatch`, lets a frontend ask the original primary
whether a command still occupies its PG's pending slot. It uses the
[metadata command request](../crates/storage/src/storage_rpc/operation_codec.rs)
with the original node, epoch, PG and complete command. The existing
boolean response contains a single byte, 0 or 1. A nonmatch reveals no
replacement data and carries no proof of application or abandonment.
The historical route checks still apply. This read grants no mutation
authority.

The [frame tests](../crates/storage/src/storage_rpc/tests.rs) freeze the
new request and retain v43 rejection evidence. The v44 composite fixtures
keep the payloads of the previous format. The authentication binding
remains v2 and embeds the v44 frame. Authenticated and plain listeners
reject adjacent versions before mutation dispatch. Deploy frontend and
storage binaries together. Durable formats and metadata command v21
are unchanged.

## LogDelivery ACL grants

The [ACL carrier](../crates/s3-types/src/lib.rs) uses
`ARGMIN-ACL-GRANTS/2\n`. The new `group:log_delivery` grantee represents
`http://acs.amazonaws.com/groups/s3/LogDelivery` independently of both
public groups. Version 1 readers cannot represent this grant. Grants remain
sorted. Version 2 preserves repeated explicit entries for owner enforcement
and GetObjectAcl readback. Canned ACLs still coalesce identical grants.

The frame participates in the canonical state digest, which advances to
**17**. [PG schema v22](../crates/storage/src/pg_store/schema_manifests/pg_schema_v22.catalogue)
pins that digest version and sets the ACL defaults for buckets, objects
and multipart uploads. The [checkpoint](../crates/storage/src/pg_store/testdata/checkpoint_v13_canonical_v17_pg_v22_sse_s3_v5.hex)
includes a LogDelivery grant. The [reclaim fixture](../crates/storage/src/pg_store/testdata/checkpoint_v13_canonical_v17_reclaim_rows.hex)
also carries the new digest. Readers require the current versions.

Checkpoint **13**, applied metadata command **21** and storage RPC **43**
retain their field grammars. The `_acl_v2.hex` fixtures pin the new
composites. [Command header inspection and full decoding](../crates/storage/src/metadata_command.rs)
both reject old and future nested ACL versions. [RPC tests](../crates/storage/src/storage_rpc/tests.rs)
also reject the old ACL inside a valid version 43 frame.

Control plane command v20, state v32, runtime map digest v3 and RPC v18
retain their grammars. With canonical state v17 the state aggregate SHA-256 is
`b53314191926c854b4d6004a54d8d37246b3566344adf7134b37112286b52e86`
and the RPC operation catalogue SHA-256 is
`5d04c8310dc7f8793dd087f32419ae1baa6f74831b3aff5c7fbd6c9913e41db4`.

## Object and bucket tag validation

The [tag carrier](../crates/s3-types/src/tag.rs) now starts with
`ARGMIN-TAGSET/2\n`. The canonical XML payload and ordering are unchanged.
Object keys reserve the literal lowercase prefix `aws:` and allow mixed-case
variants such as `AWS:`. Bucket keys continue to reserve every ASCII case
variant. The enclosing field determines which rule and count limit apply.
A version 1 reader would reject newly valid object tags on readback.

The canonical metadata digest hashes the complete stored frame. The same
logical tags now produce different bytes, so canonical state advances to
**16**. [PG schema v21](../crates/storage/src/pg_store/schema_manifests/pg_schema_v21.catalogue)
pins that version in the replica state default and constraint. There is
no migration or fallback reader.

Checkpoint **13**, applied metadata command **21** and storage RPC **43**
retain their field grammars. Readers reject previous and future tag frames.
This includes command header inspection and checkpoint validation of objects,
multipart uploads and bucket tagging subresources.
The [command fixtures](../crates/storage/src/metadata_command.rs) retain
version 21 commands with version 1 tags as rejection cases. The
`_tagset_v2.hex` fixtures record the corresponding version 2 composites.
The [checkpoint composite](../crates/storage/src/pg_store/testdata/checkpoint_v13_canonical_v16_pg_v21_sse_s3_v5.hex)
includes an upload with the key `AWS:key`. The
[reclaim fixture](../crates/storage/src/pg_store/testdata/checkpoint_v13_canonical_v16_reclaim_rows.hex)
also carries the new digest.

Control plane command v20, state v32, runtime map digest v3 and RPC v18
retain their grammars. With canonical state v16 the state aggregate SHA-256 is
`8d5b9870cfa257f589ab5799b3710b9cdeed7afbb71760928232dde08e0cf4bb`
and the RPC operation catalogue SHA-256 is
`3bd36f45cb4cfc7ec5bb2b5edafac58eb683a88e00db8698b00cf4e78649c660`.

## Object Lock deadlines in milliseconds

The preceding vector was PG schema **20**, canonical state **15**, checkpoint
**13**, applied metadata command **21**, and storage RPC **43**. An absolute
retention deadline is a Unix timestamp in milliseconds. The SQL column
`object_lock_retain_until_ms` holds the positive integer deadline. The command
and RPC encoders carry the same value as a little-endian u64. Construction
and decoding both require a positive value no larger than `i64::MAX` so any
accepted deadline can be persisted in SQLite. This includes
retention updates and lock state on objects and multipart uploads.

The old value had the same width in seconds. Reading it as milliseconds
would let protected versions expire early. Each containing format advances
and rejects the previous representation before it can be used.

- [PG schema v20](../crates/storage/src/pg_store/schema_manifests/pg_schema_v20.catalogue)
  pins the column names, constraints and state digest version.
- [Checkpoint v13 with canonical state v15](../crates/storage/src/pg_store/testdata/checkpoint_v13_canonical_v15_pg_v20_sse_s3_v5.hex)
  and [populated reclaim rows](../crates/storage/src/pg_store/testdata/checkpoint_v13_reclaim_rows.hex)
  cover materialized rows and restoration.
- [Command v21](../crates/storage/src/metadata_command_v21_sse_s3_v5_object_corpus.hex)
  and [RPC v43 with command v21](../crates/storage/src/storage_rpc/testdata/stream_creation_rpc_v43_command_v21_sse_s3_v5.hex)
  pin the composite bytes. The [RPC tests](../crates/storage/src/storage_rpc/tests.rs)
  check exact millisecond bytes for object state and retention mutations.
  The outer authentication binding stays at v2.
- The control plane carries a versioned state digest. Its command v20,
  state v32, runtime map digest v3 and RPC v18 retain their grammars.
  With canonical state v15 the state aggregate SHA-256 is
  `6b9798c185358f2e58687fa207f7de5f62a369f2fb62fdc35f1140a7de221fa4`
  and the RPC operation catalogue SHA-256 is
  `f07331d141d6c8dcf220a084a60e3cae2e32544b308d6f97040493b07e1cc442`.

## Retained shard read handles

Storage RPC **42** adds message kind 178, `RetainedReadHandlesAcquire`.
It pins historical shard files on the requesting session without granting
active read authority. The frozen acquire frame in `storage_rpc/tests.rs`
records the v42 tag and payload for rejection by the v43 reader. The v41 frame
corpora remain unchanged as rejection fixtures. The inner metadata command
and durable formats are unchanged.

The [RPC-v42 reclaim](../crates/storage/src/storage_rpc/testdata/reclaim_rpc_v42.hex)
and [optional reclaim](../crates/storage/src/storage_rpc/testdata/reclaim_optional_rpc_v42.hex)
full-frame corpora have SHA-256 values
`64af84818c07aa7163f70d87eb331b7b9b7122f47c0eb119ad1c04734464cee7`
and `ee460a341685bbf7522014e706e038a372c37ddf13d389c47be346edeabbf808`.

## Reclaim historical placement ownership

The preceding vector was PG schema **19**, canonical state **14**, checkpoint
**12**, applied metadata command **20**, and storage RPC **41**. Standard and
multipart reclaim child rows require a positive `placement_cluster_epoch`.
The command and RPC reclaim segment encodings carry that epoch after
`data_pg_id`; the canonical digest and checkpoint inventory include the new
columns. Pending commands retain historical routes from reclaim payloads until
physical cleanup retires.

The [schema-v19 catalogue](../crates/storage/src/pg_store/schema_manifests/pg_schema_v19.catalogue)
pins the physical schema. The [checkpoint-v12 populated reclaim specimen](../crates/storage/src/pg_store/testdata/checkpoint_v12_reclaim_rows.hex)
and [full composite](../crates/storage/src/pg_store/testdata/checkpoint_v12_canonical_v14_pg_v19_sse_s3_v5.hex)
have literal SHA-256 values `f89e058bddc532121993a4b295fe856896b7bfe836cb995484338b1ca8800fe7`
and `4eb502d6919114e145706cce574d3599e927a87e38ff1626d9f591ce00bcc0bf`.
The [command-v20 object corpus](../crates/storage/src/metadata_command_v20_sse_s3_v5_object_corpus.hex)
and [terminal transfer corpus](../crates/storage/src/metadata_command_v20_terminal_transfers.hex)
pin reclaim payloads with SHA-256 values
`fce289a25dcd839b562bca10d7df72294c05849e788e1d0e8102c202a94742aa`
and `f4b278c515ff8fd522d7fd9ff18d641bda56e91764b2c315b011613a6dbcb4c4`.
The [RPC-v41 reclaim](../crates/storage/src/storage_rpc/testdata/reclaim_rpc_v41.hex)
and [optional reclaim](../crates/storage/src/storage_rpc/testdata/reclaim_optional_rpc_v41.hex)
full-frame corpora have SHA-256 values
`3b04b08ed22f6318e1a999788a04f09cdb4e277de89f955ba6631c77d7903649`
and `111765a5d4f44aec353aee1d30d629c6e5f27c2fb30c96a23cbbed8661b06082`.
The v18/v13/v11/v19/v40 predecessor evidence remains immutable and current
readers reject it.

## Reclaim placement epoch predecessor evidence

Before adding placement epochs to durable reclaim segments, PG schema **18**,
canonical state **13**, checkpoint **11**, applied command **19**, and storage
RPC **40** formed the predecessor vector. The
[checkpoint-v11 reclaim specimen](../crates/storage/src/pg_store/testdata/checkpoint_v11_reclaim_rows.hex)
pins populated standard and multipart reclaim roots and child segments, their
canonical digests, exact checkpoint bytes, and checkpoint install. Its
literal SHA-256 is
`784712241982dfe58d0c1c69627b9ea22a9be908891b732028d7a2a0b3af9da5`.
The [RPC-v40 reclaim specimen](../crates/storage/src/storage_rpc/testdata/reclaim_rpc_v40.hex)
pins both reclaim layouts in command-build requests and load responses at the
full frame boundary. Its literal SHA-256 is
`3109e841830b3ed8ba1781b0371485c955348d32d48774b7bda0667f97e0f15d`.
The [RPC-v40 optional reclaim specimen](../crates/storage/src/storage_rpc/testdata/reclaim_optional_rpc_v40.hex)
pins absent, standard, and multipart stale payloads separately in Direct PUT
snapshot responses, streamed PUT finalization snapshot responses, and
delete-marker command-build requests. It also pins both layouts and absence
in current-object and specific-version delete command-build targets and their
snapshot-load responses. The absent reclaim-load response is pinned too. Its
literal SHA-256 is
`e0658e6b93ae5a77c22290599302146dce875ad900695cb7301b2b3aa6481819`.
The existing command-v19 terminal-transfer corpus pins both reclaim layouts;
the schema-v18 catalogue pins the predecessor physical table definitions.
These specimens were frozen in the evidence-only parent commit before any
writer, reader, or version change.

## Multipart completion cleanup custody

Applied metadata command **19** extends `CommitMultipartObject` after its
bucket proof with the maximum published cutoff of active UploadPart streams
and the issued prepared slots with their session identities and historical
data placements. Pending cleanup retains those placements and the command
until physical deletion succeeds. Storage RPC **40** carries the same completion
snapshot and command fields. PG schema **18**, canonical state **13**, and
checkpoint **11** are unchanged. Command-v18 and RPC-v39 specimens remain
immutable rejection evidence; command-v19 and RPC-v40 specimens pin the
current writers and readers. The
[command-v19 object corpus](../crates/storage/src/metadata_command_v19_sse_s3_v5_object_corpus.hex),
[command-v19 terminal transfers](../crates/storage/src/metadata_command_v19_terminal_transfers.hex),
and [command-v19 populated completion](../crates/storage/src/metadata_command_v19_completion_active_cleanup.hex)
pin both absence and presence of the new cutoff and prepared-slot fields. The
[RPC-v40 stream corpus](../crates/storage/src/storage_rpc/testdata/stream_creation_rpc_v40_command_v19_sse_s3_v5.hex)
pins the containing frames.

## Stream abort after allocation issuer replacement

PG schema **18** extends the pending command route sidecar with up to 4,096
sorted, unique historical data placements. Its checksum binds those placements
to the pending command identity and bytes. Route-history pruning can retain
cleanup routes after command apply removes stream and manifest rows, without
decoding the command during heartbeat collection. Canonical state **13**,
checkpoint **11**, applied metadata command **18**, and storage RPC **39** are
unchanged. The schema-17 catalogue remains immutable predecessor evidence.

PG schema **17** records the creation epoch and EC shape with each stream
allocation issuer. The epoch comes from the creation command envelope; the EC
shape comes from the storage node's validated cluster configuration. A new
primary uses that durable origin to revoke a possible unreplicated prepared
segment before stream or whole-upload abort returns. Canonical state **13** and
checkpoint **11** include the new columns. Applied metadata command **18** and
storage RPC **39** are unchanged. Schema-16, canonical-12 and checkpoint-10
remain immutable predecessor evidence. The
[checkpoint-v11 specimen](../crates/storage/src/pg_store/testdata/checkpoint_v11_canonical_v13_pg_v17_sse_s3_v5.hex)
pins the current writer and independent decoder.

## Whole-upload abort and Direct PUT sweep

PG schema **16** adds `multipart_parts.published_segment_cutoff`. Finalizing a
streamed part copies the last published append cutoff into its durable part row.
Whole-upload abort and part replacement use that cutoff when removing committed
shard files and acknowledgements, so a live duplicate append cannot republish
them after cleanup. Canonical state **12** and checkpoint **10** include the new
column; the v10 checkpoint specimen contains a part with a non-NULL cutoff.
Applied metadata command **18** carries the cutoff in committed part records,
and storage RPC **39** carries it in part-finalization snapshots and part records.
The v17 command, v38 RPC, schema-15, canonical-11 and checkpoint-9 evidence is
retained for rejected predecessor formats.
The [checkpoint-v10 specimen](../crates/storage/src/pg_store/testdata/checkpoint_v10_canonical_v12_pg_v16_sse_s3_v5.hex),
[command-v18 object corpus](../crates/storage/src/metadata_command_v18_sse_s3_v5_object_corpus.hex),
and [RPC-v39 stream corpus](../crates/storage/src/storage_rpc/testdata/stream_creation_rpc_v39_command_v18_sse_s3_v5.hex)
are compared against the current writers and decoded independently by the
format tests.

PG schema **15** adds the partial `idx_direct_put_staging_reservations`
index over reservation IDs with a non-NULL Direct PUT staging record. It
supports the bounded sweep's exact page query without visiting stream
reservations. The row format, canonical state **11**, and checkpoint **9**
remain unchanged.

Applied metadata command **17** extends AbortMultipartUpload after its
existing cleanup proof with the maximum published cutoff across active part
streams and an ordered list of their issued segment placements. The pending
install checks that complete snapshot before closing the upload. The applied
command retains custody of prepared-only streams through same-epoch recovery.
Storage RPC **38** carried the same fields in the abort builder response and
expected cleanup snapshot. The v16 command and v37 RPC specimens remain
rejection evidence; v17 and v38 frozen specimens pin the predecessor grammar.

## Direct PUT Staging and Release

PG schema **14** adds nullable `direct_put_staging` to generation
reservations. Direct PUT supplies the existing 34-byte segment placement
record followed by its original bucket-write proof. Other generation owners
use NULL. Canonical state **11** and checkpoint **9** include the column in
the generation reservation table. The [frozen checkpoint](../crates/storage/src/pg_store/testdata/checkpoint_v9_canonical_v11_pg_v14_sse_s3_v5.hex)
is 7,866 bytes with SHA-256
`3e1c06e551d6cd82a128cda7b6ddb08bd27815b6b48bac03a2b33c9c5f78916a`.

Applied command **16** appends optional staging to generation reserve,
generation release and Direct PUT commit. Reserve includes placement and
proof. Release and commit include the placement and cutoff needed to
recover an abandoned commit or confirm a release. [Frozen command
bytes](../crates/storage/src/metadata_command_v16_direct_put_staging.hex) cover
the issued grant and its handoff to release.

Storage RPC **37** returns optional staging on generation lookup and adds a
selector for the paginated object PG maintenance scan. It also contains
command v16 and checkpoint v9. Canonical proof carriers keep their existing
field widths and require state encoding 11. The prior schema, command,
checkpoint and RPC specimens remain available for version rejection.

## Published Stream Append Cleanup

Applied metadata command **15** carries the exact issued cutoff on append and
the maximum cutoff of the published manifest on stream abort. PG schema
**13** stores that maximum on each stream session. Canonical state **10** and
checkpoint **8** include it for replica comparison and transfer. Storage RPC
**36** carries it in the stream abort snapshot. The existing retained file and
acknowledgement revocation requests use the bound from the abort command.

## Stream Abort Preparation Handoff at Schema 12

PG schema **12** adds the PG-local shard write revocation table and its expiry
index. Earlier binaries could store an issuer cutoff or omit the delegated
cutoff. Version 12 permits abort cleanup to use the stored authority bound for
slots issued by the current binary. Canonical state **9** and checkpoint **7**
exclude local preparation fields and data-node revocations.

Applied command **14** adds the optional issued segment to stream abort. Its
fixed-width placement record contains the segment index and VID, the data PG,
placement epoch, EC shape and wall-clock publication cutoff. Storage RPC **35**
carries the same optional record in stream segment snapshots. Retained shard
file and acknowledgement deletion carry an optional revocation cutoff.
Immutable v14 and v35 fixtures pin the prepared-only abort and preserve
predecessor bytes.

## Local Stream Preparation Evidence at Schema 11

PG schema **11** adds the exact locally issued segment index, VID, data PG,
placement epoch, EC shape and optional authority cutoff to `stream_uploads`.
A fresh local append must match the prepared placement. Applying that exact
append clears the preparation fields while recording the manifest. The schema
test compares the complete catalogue with `pg_schema_v11.catalogue` and
rejects schema 10 and older databases.

These fields are local issuance evidence. The canonical state and checkpoint
inventories exclude them. The existing checkpoint-v7/canonical-v9 specimen
continues to restore into the current schema. Metadata command v13 and storage
RPC v34 use the same representations.

## Consolidated Owner/Window Predecessor Evidence Audit — 2026-11-04

The five formats below describe the baseline for this evidence audit. Recheck
the owning source constants before advancing a format.

| Format | Current version and owning source | Existing immutable evidence |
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
| PG SQLite schema and physical layout | `storage` | `PRAGMA user_version = 12`. Version zero is valid only with no user schema objects. | Version 12 adds the shard write revocation table and binds the preparation cutoff to the delegated publication grant used by cleanup. Nonempty version-zero state, versions 1 through 11, and 13 are rejected before initialization. Checkpoint import rejects malformed issuer fields before mutation. |
| Applied metadata-command envelope | `storage` | magic `argmin-metadata-command`; command encoding 13 | Recorded: v13 adds the stream allocation issuer to the exact generation/session creation command. All current variants have stable checksum evidence; the 30 literal v12/SSE-S3-v5 object specimens remain rejection-only beside earlier corpora. Header/full decoders reject noncurrent outer and nested versions before effects. |
| Abandoned metadata-command record | `storage` | magic `argmin-metadata-command-abandoned`; abandoned-command encoding 1 | Recorded: exact current bytes, typed framing/version failures, and resealed persisted old/new-version rejection before recovery mutation or publication |
| Metadata-command log hash chain | `storage` | private `ARGMIN-METADATA-COMMAND-LOG-V1` hash domain and opaque fixed-width `MetadataCommandLogHash` carrier version 1 | Recorded for the coordinated carrier slice: PG hash columns remain schema-bound and every exported proof carries the independent version and value; broader command-log-format evidence remains a separate row below |
| Metadata checkpoint payload | `storage` | private `ARGMCPKT` plus big-endian `u16` checkpoint encoding 7 | Recorded: v7 carries schema-10 stream issuer fields and canonical-state v9. A literal current v7/state-v9/schema-v10/SSE-S3-v5 specimen independently decodes, verifies, installs, and reopens. The complete v6/state-v8/schema-v9/SSE-S3-v5 bytes and earlier evidence remain immutable; retired/newer versions and malformed issuer rows are rejected before import. |
| Canonical metadata state digest | `storage` | private domain `argmin.metadata.pg-state` and opaque fixed-width `CanonicalStateDigest` carrier version 9 | Recorded: v9 includes both durable stream issuer fields. Prior v8 composites remain immutable; current independently versioned outer carriers append state-v9 evidence without changing their grammar versions. Replica state and every exported proof carry version and value; runtime configuration, control-plane state/commands/RPC, checkpoint, and storage-RPC readers reject noncurrent carriers. |
| Storage-node persisted runtime configuration | `storage` | canonical text beginning `argmin-storage-node-runtime-config-v5`; every present PG read route contains both proof-carrier versions and values | Recorded for the coordinated carrier slice: exact v5 text, versions 4/6, incomplete/noncurrent carrier rejection, and restart/publication coverage are owner-local |
| Storage-node RPC frame | `storage` | magic `argmin-storage-rpc-frame`; frame encoding 34 | Recorded: v34 adds delegated acknowledgement-registration deadlines, with a maximum 17-byte request increase. Bounded/unbounded acknowledgement specimens, all 37 creation composites and authentication-v2 composites are appended at v34; immutable v33 and earlier specimens remain rejection evidence. |
| Storage-node RPC authentication binding | `storage` | magic `ARGSRPCB`; binding encoding 2 | Recorded: exact request/response bytes cover absent and present transcript tags, a fixed production-derived transcript digest seals its domain/length/input grammar, typed framing/version failures are distinct owner-locally, and authenticator-valid versions 0/3 are rejected before server dispatch or mutation |
| Storage-node RPC authenticated transport frame | `storage` | magic `ARGSRPCA`; transport encoding 1 | Recorded: exact v1 bytes, owner-typed framing/version failures, allocation-ordering evidence, and valid signed inner envelopes in server-facing versions 0/2 fixtures prove rejection before authentication, dispatch, or mutation |
| Control-plane logical state | `storage` | canonical text with leading `version=32` | Recorded: owner-typed missing/unsupported-version classification and an 11,041-byte representative aggregate sealing unavailable-node observations, proof-bound singleton unavailable-PG transitions, historical-route proof-floor/provenance, destination-route evidence, PG-local metadata log epochs, topology, leases, transfers, prior-primary state, route references, and pending-command branches. Immutable v28 through v31 aggregates remain rejection-only evidence; versions 28/29/30/31/33 are rejected through both single-authority open and replicated snapshot installation without mutation or publication. |
| Control-plane command envelope | `storage` | magic `ARGCPCMD`; command encoding 20 | Recorded: owner-typed truncated/unknown-magic/unsupported-version failures and the sealed 2,799-byte all-variant v20 aggregate. Unavailable-PG begin and completion remain singleton, exact-CAS commands. Immutable v15 through v19 aggregates remain rejection-only evidence; versions 14 through 19 and 21 are rejected directly, from a valid single-authority journal without replay or file replacement, and from current WAL, restart, and peer-RPC containers before authority-state change. |
| Control-plane replicated snapshot envelope | `storage` | magic `ARGCPSNP`; snapshot encoding 1 containing logical state 32 | Recorded: owner-typed truncated/unknown-magic/unsupported-version failures, exact v1 framing around canonical empty state v32 with immutable v28/v29/v30/v31 vectors, correctly resealed versions 0/2 rejected directly and before replicated state-machine replacement, and complete state validation before dispatch, publication, or restore. |
| Control-plane RPC frame and payloads | `storage` | magic `argmin-control-plane-rpc`; frame/payload encoding 18 | Recorded: coordinated exact frame/proof grammar, owner-typed marker rejection, correctly checksummed versions 13 through 17 and 19 rejected before reservation, admission, or mutation, mutation response-loss confirmation, and an exhaustive 14,125-byte request/success/semantic-error catalogue. The immutable v14 through v17 operation aggregates remain rejection-only evidence. |
| Authenticated control-plane RPC payload binding | `storage` | untagged big-endian RPC kind plus logical payload, bound to RPC encoding 18 | Recorded: `(control-plane RPC v14 through v17, authentication envelope v1)` fingerprints remain immutable rejection evidence, while `(v18, v1)` request and response fingerprints seal the exact current inner kind/payload bytes and production-derived authenticators. Validly re-signed request and response kind mismatches are rejected before dispatch or response decoding. |
| Shared control-plane authentication envelope | `storage` | magic `ARGCPAUT`; authentication-envelope encoding 1 | Recorded: owner-typed marker/version rejection, an exhaustive exact signed v1 catalogue, and correctly re-signed versions 0/2 rejected before dispatch or mutation by control-plane RPC, Raft peer RPC, and storage-node RPC |
| Single-authority control-plane journal hash chain | `storage` | untagged CRC64 seed and transition algorithms, bound to journal-record encoding 2 | Recorded: fixed canonical-state-v32 seed, one-step and multi-step v20-command transition vectors, and exact journal-record-v2 bytes seal the current algorithm, byte order, command contribution, and containing version. Complete v28/v15, v29/v16, v30/v17, and v31/v19 seed, transition, and record bytes remain immutable rejection evidence. |
| Shared durable-journal header and frame stream | `storage` | configured magic/version plus big-endian base offset, CRC64, and length/complement frames; bound to single-authority journal file 2, Raft WAL file 2, and Raft restart artifact 6 for logical-offset semantics | Recorded: the production shared reader has typed header failures, exact owner-specific full-file fixtures seal both v2 instantiations and every frame kind, and fixed restart-v6/compacted-WAL-frame-v2 plus predecessor v5/v1 pairs seal logical replay-offset semantics |
| Authority-clock durable-state binding | `storage` | opaque 32-byte single-authority identity or Raft SHA-256 derivation domain `argmin-control-plane-clock-checkpoint-raft-v1\0`; carried without an inner marker | Recorded: a fixed Raft derivation seals the domain, field order, lengths, and byte order, while one fixed single-authority value is byte-identical across identity v1, initialization marker v1, clock checkpoint v2, and journal record v2 |
| Authority-clock restart checkpoint | `storage` | magic `ARGCPCLK`; checkpoint encoding 2 | Recorded: exact absent/present v2 bytes, typed marker rejection, storage-owned startup classification, prepared-Raft v1/v3 no-open/no-publication evidence, and complete standalone-process v1/v3 rejection before authority open, recovery, mutation, listener binding, or serving |
| Single-authority durable identity | `storage` | magic `ARGCPID\0`; identity encoding 1 | Recorded: exact v1 bytes, owner-typed framing/version rejection, and complete standalone-process v0/v2 rejection before state creation, replacement, listener binding, or serving |
| Single-authority initialization marker | `storage` | magic `ARGCPINI`; marker encoding 1 | Recorded: exact v1 bytes, owner-typed length/framing/version rejection, binding-mismatch rejection before replay, and complete standalone-process v0/v2 rejection before journal repair, mutation, replacement, listener binding, or serving |
| Single-authority journal file | `storage` | magic `ARGCPSJL`; file encoding 2 using the shared durable-journal frame stream | Recorded: exact current checkpoint/command bytes, typed header rejection, owner-specific zero/maximum frame-length semantics, record-decoding precedence, and complete standalone-process v1/v3 rejection before replay, torn-tail repair, mutation, replacement, listener binding, or serving |
| Single-authority journal record | `storage` | magic `ARGCPSJR`; record encoding 2 | Recorded: exact checkpoint/command bytes, owner-typed framing/version rejection, complete semantic-invalidity coverage, and standalone-process v1/v3 rejection before inner-command decode, replay, torn-tail repair, mutation, replacement, listener binding, or serving |
| Raft peer transport record | `storage` | untagged big-endian `u32` length prefix under the private `argmin-raft/1` TLS ALPN; the production record contains shared authentication envelope 1 | Recorded: exact framing, owner-typed empty/truncated/oversized rejection, and authenticated-server no-auth/no-dispatch evidence; incompatible framing changes advance peer RPC 5 and the independently inventoried Raft ALPN baseline |
| Raft peer RPC frame and payloads | `storage` | magic `ARGMINCPRAFTPEER`; peer RPC encoding 5, carried as the payload of shared authentication envelope 1 | Recorded: owner-typed marker/version rejection, a sealed all-frame/all-operation v5 aggregate covering the complete peer-applicable logical grammar, exact v4/v3/v2 aggregates retained, and correctly re-signed v1/v2/v3/v4/v6 rejection before OpenRaft dispatch, checkpointing, publication, or response write |
| Shared OpenRaft logical value encoding | `storage` | untagged big-endian OpenRaft primitive and wrapper codecs; the exact peer RPC 5, Raft restart artifact 6, and Raft WAL frame 2 dependency set varies by codec as recorded below | Recorded: containing-format aggregates seal every shared value and option branch; the 0.10.0 majority-membership payload retains the encoded shared values. Peer-only vote-transfer and AppendEntries changes advance peer RPC to v5; restart v6 and WAL frame v2 remain unchanged, with exact previous-format evidence retained |
| Raft restart artifact | `storage` | magic `ARGMINCPRAFT`; restart encoding 6 | Recorded: a sealed four-artifact v6 aggregate covers every field, entry kind, vote boolean, and both arms of all eight production-registered optional sites; exact v5 and v4 aggregates remain pinned, while typed malformed-frame rejection and complete noncurrent-version rejection before restore, WAL replay/repair, durable mutation, or authority construction are pinned |
| Raft restart sentinel | `storage` | magic `ARGMINCPRAFTSEEN`; sentinel encoding 1 | Recorded: exact current bytes, typed malformed-frame rejection, direct old/new rejection, and complete startup rejection beside both a current artifact and a missing artifact are pinned without durable mutation or authority construction |
| Raft WAL file | `storage` | magic `ARGMINCPRAFTWALFILE`; file encoding 2 using the shared durable-journal frame stream | Recorded: exact current all-record bytes, typed production-reader rejection, fixed restart-offset semantics, and complete restart v1/v3 rejection before replay, torn-tail repair, mutation, or authority construction are pinned |
| Raft WAL frame and records | `storage` | magic `ARGMINCPRAFTWAL`; frame/record encoding 2 | Recorded: a sealed current aggregate covers every record and entry-payload kind plus both optional arms; the exact frame-v1 full file and compacted suffix remain pinned and rejected, while typed malformed-frame rejection and complete restart v0/v3 rejection before replay, repair, mutation, or authority construction are pinned |
| Standalone route identity and initialization marker | `storage` | static route-map digest 3; combined-route digest 3; shared artifact format 3 with distinct identity/initialization magic values | Recorded: exact current identity, marker, static digest, and combined digest fixtures; separate marker magic/version failures; exact versions 2/4; deterministic post-metadata truncation/extension rejection for both artifacts |
| User and system object metadata | `server-core` | user metadata 2, system metadata 2 | [User metadata v2](#user-metadata-v2); [System metadata v2](#system-metadata-v2) |
| Shared checksum algorithm/type tag encoding | `checksum` | untagged `u8` algorithm tags 0-9, type tags 0-1, and absent-type sentinel 255 | Recorded: one checksum-owned production definition generates the complete registry plus encode/decode methods, an exact owner fixture pins every tag and the absent sentinel, direct enum casts are absent, and fixed production fixtures bind representative tags to PG schema v9, metadata-command v12, storage-RPC v28, canonical-state v8, and metadata-checkpoint v6, with all prior RPC/command/checkpoint evidence retained. |
| Encrypted checksum-metadata plaintext frame | `server-core` | checksum metadata 1; version, algorithm/type tags, big-endian `u16` UTF-8 value length, and value | Recorded: the shared name, private typed decoder, exact all-tag/option/value corpus, malformed matrix, redacted public mapping, and effective 65,514-byte value bound are pinned; correctly authenticated versions 0/2 in both current outer profiles are rejected through key-aware Head/Get and Copy source paths before response or destination mutation |
| SSE-C checksum-sealing profile | `server-core` | AES-256-GCM with 12-byte nonce and 16-byte tag, selected by outer SSE-C state 7. Provisional binding uses AAD `argmin:sse-c:checksum:v1`; committed-object binding uses the V2 checksum-purpose subject | Recorded: the exact legacy end-to-end vector remains pinned. Standard-object terminal paths rewrap the same DEK and reseal checksum metadata under one exact storage-minted object subject when customer-key authority is available; production reads open committed payload/checksum state only through that subject and reject crossed subjects and subjectless committed reads. Multipart upload and part state remains provisional until terminal completion. AWS-compatible CompleteMultipartUpload without repeated SSE-C headers and without checksum metadata retains only the exact durable provisional upload state because the server cannot unwrap the customer DEK. |
| SSE-S3 checksum-sealing profile | `server-core` | AES-256-GCM with 12-byte nonce and 16-byte tag, selected by outer SSE-S3 state 5. Provisional binding uses AAD `argmin:sse-s3:checksum:v1`; committed-object binding uses the V2 checksum-purpose subject | Recorded: the exact legacy end-to-end vector remains pinned. Every standard-object terminal path, including CompleteMultipartUpload, rewraps the same DEK and reseals checksum metadata under one exact storage-minted object subject; production reads open committed payload/checksum state only through that subject and reject crossed subjects and subjectless committed reads. Multipart upload and part state remains provisional until terminal completion. |
| Object encryption state | `storage` | SSE-C 7; SSE-S3 5, each containing the sole current `SegmentPayloadCodec` tag (`Cobblestone256SegmentV1 = 2`), `ObjectEncryptionKeyBinding` (`ProvisionalV1 = 1`, `ObjectSubjectV2 = 2`), and a stable random 128-bit encryption-instance identity distinct from the DEK-wrap nonce | Recorded: exact current and v6/v4 and earlier predecessor bytes and rejection are pinned. The retired whole-segment codec tag 1 and unknown codec/key-binding tags are rejected rather than dispatched. Exact retired SSE-C and SSE-S3 whole-segment ciphertext vectors, including their key/nonce-prefix/AAD construction parameters, remain literal immutable rejection/reference evidence even though no compatibility reader exists. Construction requires the writer's canonical zero-nonce/empty-ciphertext absence representation. The storage-owned transition accepts only exact provisional subject provenance and is one-way. Profile-aware geometry is used by stream append, retained payload reads, scavenger/backfill references, and buffer bounds. Production writers generate the encryption identity separately from the wrap nonce so terminal subject binding does not change already-encrypted segment subjects. The independently self-describing nested bump leaves PG schema 9, metadata-command 11, storage-RPC 27, canonical-state 8, and checkpoint 6 unchanged while retaining prior nested-state composites as immutable rejection evidence. The separately versioned canonical object-encryption subject is V2; exact V1 object/purpose bytes and the V1 Cobblestone context/ciphertext remain immutable rejection/reference evidence, while production emits and accepts only V2. |
| Object-tag and bucket-tag durable carrier | `s3-types` | private text frame `ARGMIN-TAGSET/2\n` plus owner-private canonical XML payload | Recorded: exact empty/Unicode/escaping frames, both cardinality profiles, typed framing/payload failures, round trips, and owner-bound API enforcement |
| ACL-grants durable carrier | `s3-types` | private text frame `ARGMIN-ACL-GRANTS/2\n` plus owner-private canonical grant payload | Recorded: exact empty and all-grantee/all-permission frames, typed framing/payload failures, round trips, and owner-bound API enforcement |
| Static cluster manifest schema | `argmin-s3` | required TOML `schema_version = 1` field | Recorded: a bounded structural preflight returns owner-private typed missing/malformed/unsupported-schema results before v1-body deserialization; the complete marker and precedence matrix, versions 0/2 at the runtime loader boundary, and every committed example/generator are pinned |
| Static topology identity digest | `argmin-s3` | private domain `argmin-static-cluster-topology-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex | Recorded: exact pre-hash bytes and digest for a compact production-codec fixture join the aggregate vectors and field-sensitivity matrix; the digest is observed inside storage's certified topology and exact storage/control-plane outer identities |
| Static process identity digest | `argmin-s3` | private domain `argmin-static-cluster-process-identity-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex | Recorded: exact pre-hash bytes and digest for the same compact fixture join aggregate/process-selection coverage, and the result is pinned in exact storage and both established-state control-plane outer identities |
| Static full-config fingerprint | `argmin-s3` | private domain `argmin-static-cluster-full-config-v1` plus canonical tagged fields, SHA-256 rendered as lowercase hex; operator version 1 | Recorded: fixed standalone and replicated vectors, collection ordering and field-sensitivity coverage, and an exact `validate` success line pin the explicit fingerprint version beside the digest |
| Static storage identity and initialization marker | `argmin-s3` | magic `ARGSSID\0`; identity encoding 1; the same bytes are retained in each initialized PG | Recorded: exact v1 bytes, private typed framing/field/version failures, bounded regular-file admission, and versions 0/2 rejected from both initialization markers and completed identities before PG or identity mutation |
| Static control-plane outer identity | `argmin-s3` | magic `ARGSCPID`; identity encoding 2 with a trailing lowercase-hex SHA-256 digest | Recorded: exact established and unestablished v2 bytes, private typed integrity/framing/field/version failures, bounded regular-file admission, and correctly resealed versions 1/3 rejected through initialization, establishment, and the production Raft startup gate before authority opening or durable mutation |
| Temporary-credential session token | `auth` | `ARGST1` envelope / version 1 | Recorded |
| Internal TLS protocol identifiers | `storage` | storage RPC `argmin-storage-rpc/1`, control-plane RPC `argmin-control-plane/1`, and Raft peer `argmin-raft/1` | Recorded: one private exhaustive registry and conspicuously named exact fixture own all three identifiers; each production TLS 1.3 client/server profile negotiates its exact current value, while adjacent `/0` and `/2` peers are rejected in both directions before application framing |

### User metadata v2

[MetadataBlob](../crates/server-core/src/metadata_blob.rs) owns the nested
user metadata format. V2 stores decoded Unicode values, including control
characters from RFC 2047 words. V1 restricted values to Latin-1 and excluded
ASCII controls.
V2 retains the little-endian total length, version byte, entry count and
length-prefixed UTF-8 key and value pairs. Keys are lowercase HTTP tokens
with the `x-amz-meta-` prefix. The request parser rejects literal controls
before decoding. Logical values stay private. The GET and HEAD renderers
encode or flatten controls before writing any HTTP header.

The original empty and populated v1 fixtures are rejection cases. V2 has
empty, ASCII, decoded Unicode and line-break fixtures. The [coordinator](../crates/server-core/src/coordinator/object_state.rs)
rejects other versions on read. [Multipart completion](../crates/server-core/src/coordinator/multipart.rs)
checks the authorized upload's bytes before committing the object. The
[publication test](../crates/server-core/src/coordinator/multipart_tests.rs)
covers v1, v2 and an unknown v3 with otherwise identical data.

Storage rows, commands and RPCs transport opaque bytes. Their outer framing
and versions are unchanged. System metadata has its own v2 bump. There is no
fallback reader or migration for prerelease v1 user metadata.

### System metadata v2

[SystemMetadata](../crates/server-core/src/system_metadata.rs) owns the nested
system metadata format. V2 stores a Latin-1 view of original HTTP field
octets in its UTF-8 content fields. The V1 writer stored UTF-8 text there;
the same serialized non-ASCII text would therefore require different bytes
on GET and HEAD. The version byte advances from 1 to 2; field tags, lengths,
and the remaining field encodings are unchanged.

Exact empty and populated V1 fixtures and a non-ASCII V1 content-field fixture
are retained as rejection evidence. V2 has exact empty, populated, and
non-ASCII fixtures. The reader accepts only V2 and rejects content fields
outside the Latin-1 octet range. Multipart completion checks that invariant
before publication. Storage rows, commands, and
RPCs carry this independently versioned blob as opaque bytes, so their outer
versions are unchanged. There is no prerelease migration.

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
| Control-plane RPC TLS protocol | Private `InternalTlsProtocol::ControlPlaneRpc` emits exact bytes `argmin-control-plane/1`. The storage-owned logical client endpoint and role-aware server-listener constructors install it as their sole ALPN under TLS 1.3. | Client connection and server worker admission both require the exact negotiated registry value before frame read, authentication, authority confirmation, dispatch, or response publication. | Recorded. The exhaustive registry fixture pins the exact identifier. Production endpoint/listener profiles negotiate it in a real current/current handshake; adjacent `/0` and `/2` peers are rejected in both directions without application bytes. Existing missing-ALPN server admission proves the worker exits before frame authentication or authority confirmation, while complete TLS exchange and deadline/failover tests remain. | Any incompatible identifier or TLS-profile semantic change advances this `/1` protocol independently, retains current and adjacent rejection evidence, and adds no fallback negotiation. Control-plane RPC frame v18 and authentication-envelope v1 advance only for their own representation changes. |
| Raft peer TLS protocol | Private `InternalTlsProtocol::RaftPeer` emits exact bytes `argmin-raft/1`. Storage-owned Raft peer endpoint and listener constructors install it as their sole ALPN under TLS 1.3. | The peer client rejects a noncurrent negotiation before writing the transport record; the peer server rejects it before authentication-envelope reading, OpenRaft dispatch, checkpointing, or response publication. | Recorded. The exhaustive registry fixture pins the exact identifier. Production peer client/server profiles negotiate it in a real current/current handshake; adjacent `/0` and `/2` peers are rejected in both directions without application bytes. Existing missing-ALPN client/server tests retain no-frame/no-authentication behavior and complete authenticated peer exchange coverage. | Any incompatible identifier or TLS-profile semantic change advances this `/1` protocol independently and retains current plus adjacent rejection evidence. The untagged transport record, peer RPC v4, and shared authentication envelope v1 follow their separate dependency rules unless their bytes or semantics also change. |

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
   Version 11 adds the primary-local stream preparation fields. Version 12 adds
   the local shard write revocation table and its expiry index.
2. The test creates a fresh current database through the production schema initializer, reads the
   complete `sqlite_schema` catalogue through storage-owned code, canonicalizes it deterministically,
   and requires exact equality with the manifest selected by `CURRENT_PG_SCHEMA_VERSION`.
3. The catalogue retains every user table, index, view, and trigger. Complete normalized `CREATE`
   statements seal columns, defaults, constraints, foreign keys, strict/rowid properties, view and
   trigger bodies, and ordinary indexes. Selecting by owning table also retains SQLite-created
   primary/unique auto-indexes whose own SQL text is null.
4. Fresh construction separately proves that it writes version 12 to `PRAGMA user_version`.
   Nonempty version-zero stores and versions 1 through 11 and 13 fail closed. Any later
   schema change with the version constant left unchanged fails against the frozen manifest.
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
| Abandoned metadata-command record | Private `ABANDONED_METADATA_COMMAND_MAGIC` followed by little-endian `ABANDONED_METADATA_COMMAND_ENCODING_VERSION = 1` in `metadata_command.rs` | `abandoned_command_log_bytes()`, reached through `MetadataCommandEnvelope::abandoned_log_bytes()` before terminal-log persistence | `decode_metadata_command_log_entry_header()` after the separately stored CRC64 is verified by `PgStore::verify_metadata_command_log_entry()` | Recorded. A fixed v1 fixture pins the complete marker, little-endian version and identity fields, and original-command checksum. The applied and abandoned readers share a private typed format error; direct fixtures distinguish missing/truncated marker and version, unknown magic, trailing data, and unsupported versions 0 and 2. Owner-local persistence fixtures reseal versions 0 and 2 with valid row checksums, send them through production recovery, and prove rejection leaves replica state, materialized-state digest, command bytes, checksum, and unpublished recovery hashes unchanged. | None for the current v1 baseline. A future incompatible record change advances this inner version and appends permanent old/new fixtures; it does not add an older-version reader. |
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

The former combined control-plane RPC/authentication row contains an outer control-plane RPC frame,
an untagged control-plane-specific authenticated payload binding, and a shared authentication
envelope. The shared envelope is also used by storage-node RPC authentication and Raft peer RPC;
it has one owner and one version audit here rather than being counted again in each consuming
protocol.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Control-plane RPC frame and operation payloads | Private `CONTROL_PLANE_RPC_MAGIC = argmin-control-plane-rpc` followed by a big-endian `CONTROL_PLANE_RPC_VERSION = 18`, big-endian kind and payload length, and a big-endian stored CRC64 computed over the magic plus little-endian version/kind/length and the payload | `encode_control_plane_rpc_frame()` is the common Unix/TLS request and response writer. The same v18 boundary governs every `ControlPlaneRpcKind` request payload, success response, semantic error response, and nested runtime-map/diagnostic representation. | `read_control_plane_rpc_frame_with_reservation()` validates the exact magic and version before interpreting the kind or payload length and before byte-budget reservation, payload allocation, authentication, or dispatch. Every non-v18 version is rejected through the private frame-format error. | Recorded. The current 14,125-byte v18 aggregate has SHA-256 `d6a3d04b98c7d2a2c6dfdcbc2e38a4d5fa5d45512235b33b0f40bbd0ba84f3ab` and covers every accepted kind, request, success codec, semantic response status, runtime-map branch, exact transition mutation binding, and transient authority-clock layout. Immutable v14-v17 frames and operation aggregates remain rejection-only evidence; correctly checksummed v13-v17/v19 fixtures reject before byte reservation or mutation. | Exactly RPC version 18 is accepted. Any incompatible outer frame, kind table, logical operation payload, response, or nested diagnostic grammar change advances the current version and appends a complete aggregate; it does not add an older reader. |
| Authenticated control-plane RPC payload binding | No independent marker. `write_authenticated_control_plane_rpc_payload()` prefixes the logical v18 request or response payload with the RPC kind encoded as a big-endian `u16`; the outer v18 frame repeats the same kind and the signed envelope binds the inner bytes. | Every authenticated control-plane request and response constructs this prefix before signing the envelope | After envelope decoding and authenticator verification, the reader rejects any inner/outer kind mismatch before returning the logical payload. | Recorded. Append-only fixtures retain `(control-plane RPC v14-v17, authentication envelope v1)` fingerprints as rejection-only evidence and pin current `(v18, v1)` request and response SHA-256 fingerprints `5261e9e25d892d569ab7a828ebd15c38995bcec3c618571c5022faab01c2573a` and `4495d60d3e3b5cc2bd733ff0b9e92c28af038c505b61fd8718e68d5a8a908ad5`. Validly re-signed kind mismatches remain rejected before dispatch or semantic response decoding. | Exactly `(v18, v1)` is accepted. This untagged subformat is bound to `CONTROL_PLANE_RPC_VERSION = 18`; incompatible changes advance that version and append evidence. |
| Shared control-plane authentication envelope | Private fixed `CONTROL_PLANE_AUTH_MAGIC = ARGCPAUT` followed by big-endian `CONTROL_PLANE_AUTH_VERSION = 1`; the covered bytes contain length-prefixed cluster/credential identity, credential version, source principal, target, operation, optional issue/expiry/sequence fields, nonce, and payload, followed by a length-prefixed HMAC-SHA256 authenticator | `ControlPlaneScopedCredential::sign_envelope()` builds the canonical covered bytes and authenticates them with HMAC-SHA256; `ControlPlaneAuthEnvelope::encode_frame()` appends the authenticator. Control-plane RPC, Raft peer RPC, and storage-node RPC all use this owner codec. | `ControlPlaneAuthEnvelope::decode_frame_classified()` validates the complete fixed marker and version through private `ControlPlaneAuthEnvelopeFormatError` before decoding any identity, role, operation, replay, payload, or authenticator field. Consumers deliberately map an unsupported envelope version to `ControlPlaneAuthRejectionReason::UnsupportedVersion`, then authenticate accepted current-version covered bytes with HMAC-SHA256 before constructing a verified operation capability. | Recorded. Production-owned exhaustive tag registries cover every source-principal, target, service, and operation encoding. A 4,093-byte aggregate of 27 production-signed v1 frames seals their exact covered bytes and HMACs, both storage-RPC message-kind forms, and absent/present arms of every optional field; the registry test also proves that the production readers accept exactly those tags. Typed owner tests distinguish truncated markers, unknown magic, and unsupported versions. Correctly re-signed versions 0 and 2 are rejected through the control-plane, Raft-peer, and storage-node server paths before credential lookup, replay evaluation, operation decoding, dispatch, response publication, or mutation; the authority/state and authentication metrics prove the no-dispatch boundary. | None for the current baseline. Any change to the marker, tag table, field order or width, optional-field grammar, nonce/payload carrier, covered-byte definition, HMAC-SHA256 algorithm, or authenticator encoding advances authentication-envelope version 1. Retain this v1 catalogue append-only and add a new version-vector fixture; do not add an old-version reader. |

RPC version 18 is authoritative for the outer control-plane frame, its kind table, all logical
request/response payload codecs, and the duplicated kind binding inside authenticated payloads.
Authentication-envelope version 1 is authoritative for the complete canonical covered-byte
definition, shared identity, target, operation, replay-field and payload-carrier layout, and the
HMAC-SHA256 authenticator algorithm and encoding. A signing-domain or algorithm change advances
version 1 even when the replacement authenticator has the same length. Changing v17 payload
semantics does not silently change the shared envelope; changing any v1-covered definition or
authenticator rule advances version 1 and requires all three consuming protocols to reject the
old/new envelope before dispatch.

### Single-authority durable-artifact evidence inventory (2026-08-09)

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
transport record contains the shared authentication envelope v1, whose payload is the peer frame
v5. The peer frame does not contain the authentication envelope. The shared envelope remains in
its own inventory above and is not counted as a peer-specific format here.

| Format | Defining marker | Current writer | First rejecting reader | Existing permanent evidence | Evidence still required |
| --- | --- | --- | --- | --- | --- |
| Raft peer transport record | No in-record marker. `write_control_plane_raft_peer_transport_frame()` writes the nonzero contained-frame length as a big-endian `u32`, followed by the exact frame bytes. TLS peers additionally negotiate private ALPN `argmin-raft/1`; Unix peers have no separate transport negotiation. In authenticated production operation, the contained frame is authentication envelope v1, which in turn carries peer frame v5. | The Unix and TLS peer clients frame every signed request and read every signed response through the common transport writer; the storage-owned peer server uses the same writer after authentication, dispatch, checkpoint/publication admission, and response signing. | `read_control_plane_raft_peer_transport_frame_classified()` reads the four-byte length and reports private typed truncated-header, empty-frame, platform-length, oversized-frame, and truncated-payload failures. It rejects zero and over-limit lengths before reservation or payload read, reserves an admitted nonzero size, and only then reads exactly that many bytes. The public conversion preserves I/O retry semantics for transport truncation while retaining protocol failures for canonicality and bounds. Only after a complete record can authentication-envelope and peer-frame decoding begin. | Recorded. An exact `00 00 00 04 70 65 65 72` fixture seals the big-endian width, length meaning, and exact payload, while the writer rejects an empty payload. Owner fixtures distinguish missing and partial headers, zero length, over-limit length, and truncated payload through the classified production reader. An authenticated server fixture carries each malformed record to the production admission boundary and proves no authentication metric, OpenRaft state, checkpoint/publication event, or response changes. Existing Unix and TLS exchanges retain complete framed request/response, absolute-deadline, allocation-admission, response-loss, and required-ALPN coverage. | Recorded for the untagged transport record. Any incompatible prefix width, byte order, length meaning, empty-record rule, or multi-record semantic advances peer RPC v5 and the private Raft TLS ALPN profile rather than adding a fallback reader. The exact Raft ALPN current/old/new negotiation evidence remains tracked by the separate internal-TLS-protocol row; Unix remains an identical-binary protocol until explicit negotiation is designed. |
| Raft peer RPC frame and payloads | Private `CONTROL_PLANE_RAFT_PEER_RPC_MAGIC = ARGMINCPRAFTPEER`, followed by big-endian `CONTROL_PLANE_RAFT_PEER_RPC_VERSION = 5`, frame-kind tag, peer identity, request/response payload, and trailing big-endian CRC64 | Request, response, snapshot-request, and snapshot-response encoders write v5 before the transport signs the complete frame as the payload of authentication envelope v1. | The classified reader validates CRC64, magic, and exact version before identity, operation, payload, or OpenRaft dispatch. | Recorded. The exhaustive 2,620-byte v5 aggregate has SHA-256 `45ecbb3d91d323efa0ace847d9de4898f11171b5e0ad1e25afaa4f8431427826` and covers all frame, operation, response, identity, vote, membership, entry, and optional-field branches. The exact 2,402-byte v4 aggregate at SHA-256 `545b8dce4a167aa276609a3c67cb3a5b67baf8d552134c964a89a15ddbaa0826`, the v3 aggregate at SHA-256 `40b998f30d8e86c27386fdc3574c706dfb5f5e189d4c5d0d4139a82253d2bd6a` and peer-v2 aggregates remain fixed rejection evidence. | Recorded for peer RPC v5. Nested command-v20 and snapshot-v1/state-v32 formats advance independently; no older peer reader is added. |
| Shared OpenRaft logical value encoding | No independent marker. Common big-endian helpers encode leader IDs, votes, log IDs, entries, memberships, snapshot metadata, and optional wrappers. Normal entries contain command-v20 envelopes; snapshot bytes contain replicated-snapshot-v1/state-v32 envelopes. | Peer request/response/snapshot writers, restart-artifact capture, and WAL-frame append call the applicable private helpers. | Each containing reader rejects its own outer version before using the shared logical decoders; no compatibility decoder remains. | Recorded. Exact peer-v5, restart-v6, and WAL-v2 aggregates seal every shared logical value and optional branch. Historical peer-v4, peer-v3, peer-v2, restart-v5, restart-v4, and WAL-v1 aggregates remain rejection evidence. | Incompatible shared logical changes advance every applicable containing format and retain append-only evidence. |

Peer RPC version 5 is authoritative for its frame magic, checksum, direction and operation tags,
identity layout, operation payloads, and the shared logical values as embedded in peer frames. The
authentication envelope independently authenticates the exact peer-frame bytes and binds the
cluster, principals, target, and operation; changing peer v5 does not silently advance shared
authentication-envelope v1. Conversely, changing the shared envelope requires the consumer-level
peer rejection evidence listed in that format's audit. Transport length framing is parsed before
either inner version, so its explicit peer-v5/ALPN binding is required even though no compatibility
window is supported.

Peer RPC v5 carries `AppendResult` without a compatibility conversion: success
includes the optional matched log ID; conflict includes the rejected log ID and
an optional bounded, strictly index-ordered list of follower samples; higher-vote
rejection preserves the complete vote. Vote and pre-vote requests carry an
optional authorizing leader vote instead of a transfer boolean. The v5 catalogue
covers both arms of each new optional field, empty and nonempty conflict hints,
and every response variant. Incorrect hint lengths and ordering fail decoding;
production dispatch tests prove a stale transfer authorizer cannot bypass the
current leader's lease. These fields are peer-only: shared durable value codecs,
restart artifact v6, WAL frame v2, authentication envelope v1, transport framing,
and `argmin-raft/1` ALPN do not change.

The 0.10.2 upgrade retains the peer-v5, restart-v6, and WAL-frame-v2 byte-exact
catalogues. The new timer, apply-worker, and RPC-draining behavior changes no
encoded adapter values. Relaxed reads remain disabled. Unix and TLS exchanges
retain transport-owned absolute deadlines; the sequential append adapter drains
finite inputs and terminates before its network instance is reused.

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
| Shared checksum algorithm/type tags | One checksum-owned production definition assigns `ChecksumAlgorithm` tags 0 through 9 and `ChecksumType` tags 0 and 1, generates both complete `ALL` registries and the wire-tag encoders/decoders, and owns optional checksum type tag 255 for absent. The representation has no independent marker. | `server-core` and `storage` call only the checksum-owned methods when writing system-metadata v2, encrypted-checksum plaintext v1, PG schema-v10 multipart columns, metadata-command v13, and storage-RPC v33; the PG values also enter canonical-state v9 and metadata-checkpoint v7. | Each containing decoder invokes the corresponding checksum-owned wire-tag decoder only after its own outer version has been accepted. PG row decoding validates the integer columns, while canonical-state/checkpoint verification binds their raw values. | Recorded. The owner registry and exact fixtures pin every checksum tag. Storage fixtures bind representative tags to the current v10/v13/v33/v9/v7 vector, while the prior v9/v12/v28/v8/v6, v9/v11/v27/v8/v6, v7/v9/v25/v6/v4, v7/v9/v24/v6/v4, v7/v9/v23/v6/v4, and v6/v8/v22/v5/v3 vectors plus checkpoint-v2 aggregate remain immutable evidence. | Any incompatible checksum-tag change advances every current containing format. The stream-incarnation authority slice changed those containers without changing checksum tag bytes. |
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

This section records the original version 1 decision. The
[current tag format](#object-and-bucket-tag-validation) has since advanced to
version 2. [ACL grants](#logdelivery-acl-grants) have also advanced to version 2.

At the time of this decision the durable tag representation was also the AWS response XML, and the ACL
representation was an unframed line grammar. Although both parsers are exact and owner-local, their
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
