# S3 Operation Error Matching Plan

> **Active · 2026-12-15** · [Roadmap](README.md#active-plan-inventory)
>
> **Decision** — Enforce error contracts through Rust types, ownership, module
> privacy and exhaustive matches. Use wire tests and selected AWS observations
> to establish behavior the compiler cannot prove.

## Current status

| Area | Implemented | Remaining |
| --- | --- | --- |
| Request selection | 61 Smithy operations plus CORS OPTIONS and REST POST Object. Copy and part-copy are distinct effective operations. | Make dispatch exhaustive over typed handlers as each operation moves off the legacy path. |
| Model and wire evidence | 112 operations in the pinned model. Of 17 modeled error associations on routed operations, 12 are applicable and five unsupported. 41 local response identities cover 35 ordinary XML, five pre-commit completion XML and one headers-only response. | Add independent wire cases alongside changed paths. These counts measure different things and give no percentage of error coverage. |
| Production paths | Ordinary PutObject (buffered and streaming), GetObject and selected pre-operation intake failures reach the new mapper. | Narrow the remaining broad error inputs. Other operations still use legacy paths, including CopyObject, UploadPart and POST Object. |
| Storage and transport | Conditional evaluation, mutation evidence, retry pressure, publication recovery, GET preflight and committed aborts have production-path regressions. | Retain recovery and lifetime guarantees as more producers move to typed results. |

The 32-commit baseline passed formatting, Clippy and 9,557 local tests. The
storage boundary failure found in review is resolved in slice 1.

## Problem

A broad `ServerError` lets one operation expose an error that belongs to another.
Past regressions include conditional failures on unconditional requests and
overload reported as `OperationAborted`/409 instead of `SlowDown`/503. The most
valuable work so far preserves the facts needed to tell these cases apart,
including what happened to a write when a retry budget ran out.

The removed source scanner made ordinary refactors depend on updating a second
description of the code. The retired response fingerprint detected changes after
rendering but could still accept the wrong XML template. Narrow the producer's
result and test the bytes a client receives.

## Implementation Slices

### 1. Simplify the existing paths before expanding scope

- [x] Both PUT test receipts now use the same static recovery path. They
  reload the durable command from the primary and require an exact match
  before settling it. The stale receipt regression requires the specific
  `PendingCommandChanged` rejection before recovery. The existing storage
  boundary check passes unchanged.
- [x] Removed the scoped error source scanner, its invoking test and the
  embedded baseline. Retained the protocol permission test, wire fixtures
  and offline Smithy consistency checks. Evidence references are navigation
  aids. Tests no longer read Rust source to infer behavior.
- [x] Derive wire IDs once from the request trace and host at intake. Bind
  them to the selected contract. Error rendering, GET preflight, streaming
  PUT workers and committed GET aborts use the contract's IDs. The socket
  regression interleaves GET and PUT on one host and checks XML and headers
  against each request's transport trace. The partial GET regression checks
  the request and trace IDs at abort and transport cancellation.
- [x] Bind the HTTP head to a fresh trace at [intake](../crates/server-http/src/http/request/intake.rs).
  Parsing consumes the head and yields one request carrying its endpoint and
  context. Production dispatch, worker recovery and streaming PUT preparation
  derive identity from that request. The selected contract owns the context,
  and a mapped failure retains that contract. The
  [handoff](../crates/server-http/src/http/contracts/mapped/handoff.rs)
  consumes a dispatched response without a second trace or contract input.
  The CORS worker, body and transport retain the same owner until completion
  or cancellation. A committed GET abort records its failure separately.
- [x] Restrict mapped response construction to the renderer. The serve layer
  can supply headers from an actual CORS lookup or request connection closure.
  Only the private handoff applies closure to the rendered response.
  HEAD suppression remains a transport decision. Legacy builders still use
  raw responses until dispatch migrates.
- [x] Retire runtime fingerprinting, the digest and header normalization pass,
  binding failures and their mutation tests. Compile-fail examples cover stale
  IDs before dispatch, swapping the owner and modifying the rendered document.
  Keep real conversion failures, request signatures, object checksums, verified
  EOF, framing and the Smithy pin.
- [x] Route ordinary buffered PUT and GET exclusively through
  `http/contracts/buffered.rs`. The router binds the request to its operation.
  `LegacyOperation` excludes ordinary PUT and GET and carries the source header
  for CopyObject. Signed dispatch tests cover successful copies and verify that
  empty or malformed copy sources leave the destination unwritten.
- [x] Bind streaming PUT to its request target in the
  [router](../crates/server-http/src/http/router/streaming.rs). Selection and
  parsing consume the same intake. Contract construction and preparation
  take the bound PUT. Signed fixtures use the listener's selection path and
  cover root requests, copy-source headers and UploadPart separately.

### 2. Finish typed PUT, GET and protocol intake

#### Slice 2 completion checklist

Finish these paths before adding operations. For each producer, narrow the
result at its origin, exhaustively map the permitted outcomes and retain the
diagnostic separately. Delete the corresponding runtime permissions and
generic identities in the same change. Add independent wire and precedence
regressions, including competing failures and cleanup where applicable.

1. [x] Ordinary PUT checksums. Bind declaration, body verification and
   metadata to one request in both modes. Cover Content-MD5, SDK algorithm,
   inline and trailing values, missing trailers, retention and conditional
   headers. Require verified bytes or a verified session before publication.
2. [x] PUT and GET encryption. Narrow SSE-C, operation-specific rejections
   and unsupported capabilities, including missing providers.
3. [x] Finish PUT header validation and precedence.
   - [x] Object Lock declarations, explicit and default retention, legal hold
     checksum requirements, configuration changes and millisecond expiry.
   - [x] Inline object tags in both PUT body modes.
   - [x] Metadata limits, website redirects and storage class validation
     in both PUT body modes.
   - [x] Canned ACLs, explicit grants and their precedence.
4. [x] Finish ordinary GET validation and execution.
   - [x] Range, part number, response overrides, checksum mode and permission
     to report malformed version IDs.
   - [x] Missing keys and versions, current and explicitly selected delete
     markers, and permission to disclose these outcomes.
   - [x] Narrow the remaining bucket and live-object authorization failures,
     including expected-owner mismatches and same-account denial details.
5. [ ] Narrow authentication, protocol intake, body transport and worker
   failures across the migrated paths.
   - [x] Investigate signed GETs with embedded tabs in checksum-mode values.
     AWS's echoed canonical request trims terminal tabs and collapses interior
     tabs with spaces. SigV4 canonicalization now uses that rule, so correctly
     signed requests reach checksum-mode validation or execution; the targeted
     raw-wire comparison covers both AWS and the local server. The AWS SDK
     signer preserves tabs in its signature, so the signer differential tests
     pin that distinction separately and compare tab-free values.
   - [x] Streaming PUT mode selection now returns a privately constructed
     rejection for missing or malformed decoded length, oversized declarations
     and unsupported streaming tokens. Mode selection consumes the router-bound
     PUT, and a rejection retains that same PUT through rendering. This avoids
     granting these validation errors through the generic mapper. Raw
     ObjectTooLarge and UnsupportedStreamingToken are no longer permitted for
     streaming PUT validation.
   Socket tests pin each wire document and selected identity. Decoded length
   uses signed 64-bit parsing: malformed, negative, and out-of-range values
   retain distinct internal identity while rendering AWS's 411 document;
   `+3` and `-0` parse successfully. Oversized valid declarations render the
   proposed and maximum sizes with HostId and no Resource. UploadPart and
   legacy paths retain their existing projection from the same parser.
   Targeted AWS comparisons established these documents and the unsupported
   token response.
   - [x] Correct body-phase incomplete uploads: a valid terminal chunk before
     the declared decoded length now yields `IncompleteBody` with expected and
     provided byte counts. Signed and unsigned uploads, including a 5 GiB
     declaration with three received bytes, match targeted AWS comparisons.
     Signed mode verifies the terminal signature, trailer signature and
     framing before selecting the short-body outcome. A signed request with
     no trailers returns count-free `IncompleteBody` even when the decoded
     length is exact. Independent AWS and socket regressions cover all six
     competing cases. The decoder owns decoded-byte shortfall evidence, while
     the private presigned body reader owns raw wire-byte evidence, which can
     report more bytes than declared. The generic mapper accepts neither
     count-bearing cause. A shared XML renderer consumes one of these private
     evidence types. Socket regressions verify the wire body, mapping identity
     and publication exclusion.
   - [x] Reconcile under-declared aws-chunked payloads. PutObject trailer modes
     return the trailer-chunk `InvalidRequest` when the declaration ends inside
     a data chunk, after verifying that chunk's signature but before inspecting
     its terminal signature or trailers. If the declaration ends exactly at a
     chunk boundary, including zero, PUT returns counted `IncompleteBody` after
     verifying the remaining framing and signatures. Signed mode without
     trailers also returns counted `IncompleteBody`. No decoded bytes beyond
     the declaration reach PUT storage ingestion, even across decoder feeds or
     the internal segment boundary. UploadPart trailer modes authenticate the
     full wire chunk and store and checksum only the declared prefix. They
     accept at most 1,024 excess decoded bytes; more returns
     `MalformedTrailerError` without replacing an existing part. A checksum
     for the full three-byte payload returns `BadDigest` when the declared
     prefix is two bytes. Signed UploadPart without trailers returns counted
     `IncompleteBody`. Producer-owned evidence supplies counted documents.
     Targeted AWS comparisons, local wire regressions and multipart readback
     pin the boundaries, precedence and publication results.
   - [x] Streaming PUT body read failures carry producer-owned read-failed or
     timed-out evidence through the mapped response, including presigned
     streaming requests. The private frame reader classifies failures and
     checks route validity before cleanup, so cleanup cannot change an
     observed timeout into storage pressure. Presigned PUT and UploadPart
     use route-bounded frame waits, allowing route replacement to interrupt
     idle bodies. Each frame keeps one absolute idle deadline across
     publication wakeups and same-generation route renewals; a renewed route
     cannot itself produce a body timeout. The raw `InvalidRequest` mapper no
     longer admits a request-body failure. Socket regressions half-close
     requests, leave bodies idle, exercise route replacement, and expire a
     route after cleaning a promoted PUT session. Paused-clock regressions pin
     the idle deadline across publication and renewal. UploadPart retains its
     legacy response path for these transport outcomes until that operation
     migrates.
   - [x] The aws-chunked decoder owns the non-final short-chunk evidence for
     streaming PUT. Its scoped result carries the parsed chunk number and
     size to a selected `InvalidChunkSizeError` response. Raw
     `InvalidChunkSize` no longer has generic PUT mapper permission. A
     decoder regression checks the evidence. Socket regressions pin the 403
     XML and selected identity, including a promoted session whose explicit
     abort must complete before the response. UploadPart still uses its legacy
     response path.
   - [x] The private presigned body reader owns the computed digest when raw
     bytes exactly match the declared length but not the streaming payload
     marker. Streaming PUT renders that evidence as its selected
     `XAmzContentSHA256Mismatch` response; raw
     `PresignedStreamingContentSHA256Mismatch` has no generic PUT mapper
     permission. A socket regression pins the complete XML, request identity,
     diagnostic identity and publication exclusion. UploadPart keeps its
     legacy response path until its operation migration.
   - [x] Buffered protocol body collection privately owns size-limit, read,
     idle-timeout and pre-authentication deadline failures. Scoped GET renders
     these through selected request-body identities; the protocol mapper no
     longer permits raw `InvalidRequest` or `MaxMessageLengthExceeded` at that
     stage. Socket tests pin all four documents, request IDs and diagnostic
     identities. POST Object's pre-authentication wait and other legacy
     operations retain their existing source-error paths.
   - [x] HTTP request construction after Hyper intake is infallible. Hyper
     rejects malformed Content-Length framing before dispatch; there is no
     request-parsing error identity to grant. Intake retains raw header octets
     and builds a textual view only for requests containing non-UTF-8 values.
     Unrelated obs-text cannot preempt authentication or publication, while
     SigV4 canonicalization uses the original signed octets and operation
     validators can inspect original bytes. Socket regressions cover signed
     and anonymous GET and PUT with raw obs-text and malformed framing. Targeted
     AWS comparisons also pin authentication of signed raw header octets.
     System content headers retain their original octets through storage and
     GET/HEAD conversion. User metadata interpretation, metadata limits,
     request-section limits and ACL XML use the original bytes. Targeted AWS
     comparisons cover readback, the raw-byte size boundaries and ACL errors.
     Hyper's pre-dispatch 400 carries a generated request ID at the transport
     boundary without inventing a request-parsing contract identity.
   - [x] The aws-chunked decoder owns malformed framing and completed decoded
     length evidence for streaming PUT. Its scoped result renders AWS's
     count-free `IncompleteBody` document while retaining the specific internal
     cause, without generic `MalformedChunkedBody` mapper permission. Evidence
     cannot be constructed from a raw error or an incomplete decoder. Decoder,
     socket and targeted AWS regressions pin the XML, diagnostic identity,
     publication exclusion and cleanup of a promoted session. UploadPart
     retains its legacy response path.
   - [x] Terminal aws-chunked handling is independent of decoder feed size:
     signed non-trailer PUT rejects trailing bytes before publication, while
     trailer modes ignore bytes after complete terminal framing. Completion
     comes from decoder state, so a later failed feed cannot yield completed
     evidence. Invalid octets in unsigned checksum trailer values reach
     checksum verification and produce its specific `InvalidRequest` response.
     The count-free wire code and redacted decoder cause agree in diagnostics.
     Local and targeted AWS regressions cover these boundaries.
   - [x] AWS permits aws-chunked terminal lines up to 1 MiB including CRLF.
     The decoder counts a split CRLF as the delimiter, with unit and AWS wire
     regressions at the 16 KiB former limit and the 1 MiB boundary. Fragmented
     lines scan only new wire bytes, avoiding repeated scans of the accumulated
     prefix.
   - [x] For signed non-trailer PUT, a decoded-length mismatch remains pending
     until the HTTP body ends. Trailing bytes after terminal framing select
     count-free `IncompleteBody` ahead of either counted shortfall or overrun,
     regardless of feed boundaries; a clean terminal body still selects its
     counted outcome. Decoder and split-socket regressions cover both orders.
   - [x] Signed non-trailer UploadPart uses the same terminal-before-length
     precedence. Its legacy HTTP path renders malformed framing with the
     count-free `IncompleteBody` document, and rejected replacements preserve
     the previously staged part. For both PUT and UploadPart, forbidden body
     trailers are checked before pending counted length outcomes. Targeted AWS,
     local socket and part-preservation regressions cover these cases.
   - [x] Buffered GET and PUT actual-response CORS enrichment takes rules from
     a bucket snapshot and carries its evidence in the operation result. The
     request-shared mutable capture has been removed. Deletion and recreation
     regressions cover full, range and part-number GET, PUT success, missing
     objects, missing buckets and expected-owner rejections. A successful PUT
     owner precheck supplies CORS only until write authorization captures its
     bucket; authorization replaces that view if the bucket incarnation changes.
     Reservation cleanup preserves the authorization outcome and acquired CORS
     evidence. A loaded snapshot without its required CORS view suppresses any
     later bucket lookup.
     If authorization finds the bucket deleted, it also supersedes the precheck
     view. Validation failures before authorization retain the precheck view.
     Confirmed missing buckets suppress later CORS lookups. Failures before
     bucket acquisition still load CORS independently.
     Buffered wrong-region GET and PUT use the same bucket observation for
     the region hint and CORS evidence. A failed CORS observation preserves
     AuthorizationHeaderMalformed and suppresses a later bucket lookup.
     Targeted AWS comparisons show that a missing account-regional bucket
     supplies a name-derived region hint for bucket-level GET, while object
     GET and PUT omit the hint, with or without Origin. Typed object paths
     follow that route distinction.
   - [x] Streaming PUT carries CORS evidence from its authorization snapshot
     through body verification, direct and promoted finalization, and failure
     rendering. Deletion and recreation after dispatch cannot substitute a
     bucket's rules. Missing buckets suppress a later lookup; authentication
     and transport failures before acquisition retain the independent lookup.
     Wrong-region authentication derives the region hint and CORS rules from
     one bucket observation. A preparation worker failure has unknown
     acquisition status and suppresses enrichment rather than reopening a
     bucket by name. Failed optional observation preserves the wrong-region
     authentication rejection.
     Reservation release failure and cancellation regressions cover both
     provenance and request lifetime. Targeted AWS comparisons pin actual
     CORS headers on a signed successful PUT and a pre-acquisition 411.
   - [x] UploadPart and POST Object carry CORS from their authorization bucket
     snapshots through body verification and final response rendering. An
     UploadPart target rejection captures CORS with the target precheck, which
     precedes header validation and current-policy authorization; a later
     authorization snapshot supersedes that precheck view. Missing buckets
     suppress late lookups, while failures before a bucket observation retain
     independent CORS enrichment. UploadPart uses the same target validation
     and object-scoped authentication with or without Origin, preserving
     NoSuchBucket ahead of malformed upload IDs and the route-specific
     wrong-region hint. Storage returns
     the latest POST authorization observation alongside session-creation
     failures, including failures after retries or reservation cleanup.
     UploadPart query-shape rejection retains the router-selected bucket for
     pre-acquisition CORS enrichment, while missing and empty upload IDs keep
     their InvalidArgument precedence over bucket existence.
     Deletion, recreation and post-authorization failure regressions cover
     successful responses and rejected bodies. Targeted AWS tests pin actual
     CORS headers and exact error codes for UploadPart with a missing upload
     or bucket.
     Actual-response CORS reflection now carries the original Origin octets
     through HTTP conversion. Targeted local and AWS PUT/GET regressions pin
     successful publication, raw reflected bytes, and ordinary readback when
     the Origin contains non-UTF-8 octets.
     Preflight uses the same byte-preserving reflection. Targeted local and
     AWS OPTIONS regressions cover raw and UTF-8 non-ASCII Origin values and
     reject invalid requested header names with the AWS BadRequest document.
     Requested header names use S3's observed ASCII graphic grammar (except
     colon), which accepts punctuation rejected by HTTP token parsers. The
     rejection quotes only the untrimmed offending list entry. Successful
     echoes lowercase and trim entries, join them with comma-space, and discard
     only raw empty trailing entries. Retained empty or whitespace-only entries
     require an allowed-header pattern match like every other entry.
   - [x] S3 routing now binds its selected rejection to the originating
     request context before buffered dispatch or streaming entry returns.
     Rendering consumes that bound value, so neither the contract boundary nor
     the wire renderer accepts independently supplied IDs, resource or
     admission. Raw routing errors have no generic `Contract::permits`
     permission or `source_identities!` branch. Router, socket and targeted AWS
     regressions pin identity, lifetime and wire output. NUL keys use an empty
     400 response with a distinct empty-routing diagnostic; malformed UTF-8
     keys, invalid bucket names, unknown methods and unsupported object methods
     use their respective AWS documents. NUL bytes in either target component
     take precedence over UTF-8, bucket and key-length failures; malformed key
     UTF-8 precedes bucket validation. Lookup classification uses the shared
     storage `BucketName` rules: valid current names retain their typed handle,
     historical 3–255-byte names with ASCII letters, digits, periods, hyphens
     or underscores select NoSuchBucket, and remaining names are invalid.
     Creation still uses the current bucket-name rules. Invalid bucket and URI
     responses close the connection, as does an unknown HTTP method. Routing
     rejects malformed PUT targets before large-body collection. Exactly two
     leading slashes address the normal bucket and key; three select an empty
     bucket, while a slash within the key remains part of the key. The router
     carries its selected decoded bucket name into error rendering. Invalid
     bucket XML uses decimal references for prohibited control characters.
     For a key over 1,024 bytes, one coordinator bucket handle supplies both
     existence and CORS evidence: a missing bucket produces NoSuchBucket and
     an existing bucket produces KeyTooLongError. The mapper accepts only a
     privately constructed resolved routing failure, so a pending key-length
     rejection cannot skip that observation. KeyTooLongError closes the
     connection. NoSuchBucket permits reuse when the request body is empty or
     consumed; an early rejection of a nonempty PUT body closes it. The
     observation worker's JoinError follows the mapped protocol worker path
     through flush or cancellation. Targeted AWS and local tests cover GET,
     PUT and HEAD with and without Origin. Historical lookup-name syntax
     remains observable as AWS's NoSuchBucket versus InvalidBucketName
     selection in both us-east-1 and us-west-2, even though these tests cannot
     establish the existence of a pre-2018 bucket.
   - [x] Bucket and object tagging GET, PUT and DELETE carry actual-response
     CORS evidence from the same bucket handle used for authorization. A
     scoped coordinator result retains that evidence on denial and after a
     storage mutation fails; a confirmed missing bucket suppresses a later
     lookup. Requests without Origin do not load the CORS view.
     Bucket tagging mutations and object tagging operations carry the loaded
     bucket incarnation into storage. Mutations reject a different incarnation
     before publication; object tag reads recheck the incarnation after loading
     either an object or an absence result, using the admitted certified bucket
     read route so the check remains valid during PG peering. This also avoids
     nested write reservations and their expiry race. Uncontended bucket tagging mutations
     use at most two bucket metadata reads, including authorization.
     Deterministic tests replace the bucket after authorization and
     verify that all five operations reject the replacement promptly without
     changing its tags. Tagging authentication retains one bucket observation
     for CORS on failure, and requests without Origin skip the region
     observation. It omits the region header on wrong-region and unknown-key
     responses. Socket regressions delete and recreate the bucket after dispatch and check
     original CORS rules on success and failure, as well as absent CORS for a
     missing bucket later created. Targeted AWS tests pin actual CORS headers
     on the six tagging methods.
     Storage-owned object metadata mutation failures now retain publication
     knowledge and semantic cause. For bucket and object tagging mutations,
     unresolved publication selects opaque InternalError ahead of retry or
     conflict mapping. The exact-command retry producer carries unresolved
     publication knowledge and the original failure through retry-budget
     exhaustion, including a transferred-recovery wait that exhausts its
     budget while the command remains pending. Storage-boundary regressions
     cover both handoffs. Storage now produces a distinct, publication-excluded
     conflict only when a pending mutation for the same target differs solely
     in its tagging post-image. Tagging maps that evidence to OperationAborted;
     retry-budget pressure maps to SlowDown, and unclassified contention stays
     opaque. Producer and coordinator regressions cover these distinctions.
     Independent wire and AWS precedence regressions are still needed before
     closing the tagging migration.
   - [ ] Migrate other operation families to request-owned bucket snapshots.
     Their actual-response CORS worker still reopens the bucket after dispatch.
6. [ ] Remove `Contract::permits` and generic `source_identities!` selection
   from the migrated paths. Require compile-fail coverage for forbidden
   constructions and wire evidence for each permitted response. Avoid a
   replacement runtime table or a catch-all conversion to 500.

Keep the measured GET transport design and cluster-owned retry budgets.
Defer transport tuning and RPC changes solely to relocate those budgets.

#### Progress and evidence

- [x] GET encryption header validation produces a narrow result tied to the
  selected GET. The raw mapper no longer accepts
  `InvalidManagedEncryptionReadHeader`. The diagnostic carries the offending
  header only. The [legacy renderer](../crates/server-http/src/http/response.rs)
  requires a router-issued `LegacyRoute` and retains its wire IDs. Compile-fail
  examples cover context substitution, direct multipart selection and passing
  the GET handler's `BufferedObject` to the legacy renderer.
  [Socket tests](../crates/server-http/src/http/serve/tests/error_contracts.rs)
  pin the GET and multipart completion documents independently, including
  validation precedence, framing and IDs.
- [x] [Customer encryption validation](../crates/server-http/src/http/encryption.rs)
  distinguishes incomplete fields, duplicate declarations, key length, key digest,
  algorithm and transport errors. PUT uses a single encryption choice for policy
  and execution. Both PUT modes reject a repeated managed algorithm before
  write conditions and checksums. Other encryption validation follows those
  checks. Duplicate customer fields precede conflicts with managed methods
  or KMS key IDs, which in turn precede missing customer fields.
  PUT and GET distinguish a key with no decodable quartet from invalid padding
  and a digest mismatch. Both ignore unused Base64 padding bits in the key
  and check the digest against the decoded bytes. A changed key byte with the
  original digest fails before publication. Rejected key values that AWS
  echoes stay confined to the wire response. Encryption argument text preserves
  literal double quotes.
- [x] [PUT preparation](../crates/server-http/src/http/contracts/put.rs) binds
  blocked SSE-C and missing providers to the selected write. The generic mapper
  no longer accepts raw SSE-C errors, InvalidDigest or NotImplemented for PUT
  or GET. Missing write providers and unsupported KMS remain local 501s.
  A missing read validator remains an internal failure.
  [GET execution](../crates/server-core/src/coordinator/read.rs) checks for
  missing customer credentials before conditions and validates a supplied key
  afterwards, including range and part requests. An incorrect key returns
  the SSE-C specific AccessDenied message. The wire tests check the full XML.
- [x] The December 2026 [AWS GET comparisons](../crates/s3-tests/tests/object_crud.rs)
  returned two documents for the same KMS ID. Local GET names the unsupported
  x-amz-server-side-encryption-aws-kms-key-id header and echoes its value.
  Object attributes and multipart responses omit the ID.
  [SSE-C comparisons](../crates/s3-tests/tests/sse_c.rs) also saw both orders
  for managed headers versus incomplete SSE-C fields and for a bad customer
  algorithm versus a bad digest. AWS GET both accepted and rejected an otherwise
  matching key digest prefixed with punctuation. Local GET requires a canonical
  digest, as PUT does. [Local tests](../crates/server-http/src/http/serve/tests/error_contracts_encryption.rs)
  pin managed headers first and the key digest before the customer algorithm.
  They check both PUT modes, diagnostic redaction and provider failure before
  any body session starts.
- [x] Buffered GET parses `versionId` and the read conditions once. Invalid
  versions cannot supply a subject for conditional evaluation.
  The shared parser accepts `null` or canonical positive decimal IDs.
  [Selection tests](../crates/server-http/src/http/contracts/tests/permissions.rs)
  verify that `%2B1` and `%2B01` cannot acquire conditional subjects.
  [Socket tests](../crates/server-http/src/http/serve/tests/error_contracts_conditions.rs)
  pin validation precedence and the distinct copy errors.
- [x] [Ordinary GET selection](../crates/server-http/src/http/contracts/buffered/selection.rs)
  distinguishes full, range and part reads. A malformed range alone is
  ignored. Any Range header conflicts with `partNumber`, even if either
  value is malformed. Part numbers outside 1 through 10000 fail at
  validation. Only an [authorized read snapshot](../crates/server-core/src/coordinator/read.rs)
  can supply the part count or object size for the corresponding 416.
  The scoped mapper no longer accepts raw `InvalidArgument`, `InvalidRange`
  or `InvalidPartNumber` sources. Response overrides require authentication
  and apply only to successful GETs, including range and part responses.
  [Socket tests](../crates/server-http/src/http/serve/tests/error_contracts_conditions.rs)
  check the actual Latin-1 bytes, error identities and stages.
  A positive suffix on an empty object returns a full 200 response with
  any requested checksums and overrides, without Content-Range. A zero
  suffix or starting offset on that object returns 416.
- [x] The same authorized snapshot selects the bytes and their checksum.
  [Raw GET comparisons](../crates/s3-tests/tests/checksums.rs) cover
  `x-amz-checksum-mode: ENABLED` and omission. With checksums requested,
  full ranges on single PUTs and multipart uploads with several parts use
  the object checksum. An exact part range or `partNumber` uses the stored
  part checksum, including the sole part of a one-part upload. A default
  object checksum can also cover that sole part. Other partial spans omit
  both checksum headers. Empty parts return 200 with the multipart count
  and no Content-Range, even when earlier parts contain data.
- [x] [GET checksum mode](../crates/server-http/src/http/contracts/buffered/selection.rs)
  accepts omission or a single case-insensitive `ENABLED` value. Only the
  validated mode reaches full, range and part rendering. An invalid single
  value returns InvalidRequest. Repeated fields return InvalidArgument
  with the second value, even when the first is invalid. The error document
  interprets that value's wire octets as Latin-1 without changing the signed
  headers. Neither rejection acquires a conditional execution identity.
- [x] [Query lookup](../crates/server-http/src/http/request.rs) splits before
  decoding and keeps the first occurrence across equivalent name spellings.
  A literal plus decodes to a space and `%2B` to a plus. Malformed UTF-8
  follows the shared S3 replacement rules. Every response override value
  must be representable in Latin-1, including later duplicates. The
  [two-version test](../crates/s3-tests/tests/range.rs) checks the payload,
  version ID, overrides and If-Match against the same selection.
  GET accepts twelve ASCII alphanumeric characters for the expected owner
  syntax check. A well-formed mismatch returns AccessDenied.
- [x] [Targeted AWS comparisons](../crates/s3-tests/tests/range.rs) pin
  the complete selection error documents and competing failures. Expected
  owner and encryption checks precede selection errors. Plain GET checks
  part selection, overrides, checksum mode and version in that order.
  A conditional header, even an ignored date, changes the order to
  overrides, version, part selection and checksum mode. Disclosure of an
  invalid version requires `s3:ListBucket` with the decoded object key as
  `s3:prefix` for a plain request. With a conditional header, S3 instead
  checks `s3:ListBucketVersions` with the prefix absent, even for an ignored
  date. Cross-account tests grant the two permissions separately. For valid
  selections, missing keys and failed conditions precede a 416.
- [x] [GET discovery](../crates/server-core/src/coordinator/authz/discovery.rs)
  evaluates `s3:ListBucket` with the decoded object key as `s3:prefix` for
  missing keys and missing valid versions, including conditional reads.
  A delete marker uses the same disclosure decision inside the storage
  callback. Matching and nonmatching prefix grants and denies are tested
  against AWS for all four outcomes and malformed versions. Only live
  objects proceed to conditional evaluation and byte selection. The generic
  mapper no longer accepts raw missing-key, missing-version or delete-marker
  errors.
  [Wire comparisons](../crates/s3-tests/tests/range.rs) cover full, range and
  part reads with enabled and suspended versioning. A current marker returns
  404 NoSuchKey with marker and version headers. Requesting its version
  returns 405 MethodNotAllowed with Allow and Last-Modified as well.
  An explicit listing deny overrides owner access and identifies the denied
  action to a same-account caller. Keep cross-account 403 messages generic
  until [organization membership](../guides/aws-compatibility.md#14-accessdenied-does-not-yet-match-aws-principal-specific-error-text)
  can be established. Hidden errors carry no marker metadata.
- [x] [GET bucket and live-object authorization](../crates/server-core/src/coordinator/authz/discovery.rs)
  distinguishes missing buckets, owner mismatches, denied live reads and
  explicit same-account object policy denials. The generic mapper no longer
  accepts raw AccessDenied or NoSuchBucket for GET. Valid requests check the
  owner on their read snapshot. Rejected requests check the bucket before
  disclosing a selection, header or version error. A missing bucket takes
  precedence even over a malformed expected owner. The first owner field
  determines the result. Invalid values echo the header octets as Latin-1.
  [AWS comparisons](../crates/s3-tests/tests/range.rs) cover both ownership
  modes, competing conditions and unsatisfiable selections. An explicit
  deny identifies the decoded key and the evaluated action, including
  `s3:GetObjectVersion` for an explicit null version. A wrong owner remains
  generic. [Socket tests](../crates/server-http/src/http/serve/tests/error_contracts_conditions.rs)
  check the admission and execution identities and absence of conditional
  evaluation.
- [x] GET and HEAD lifecycle expiration comes from the bucket handle used
  for read authorization. Current-object reads request the lifecycle view
  with the original bucket snapshot. A bucket without lifecycle rules retains
  the cached fast path. Deletion and recreation regressions cover full, range
  and part reads and prevent replacement-bucket lifecycle rules from entering
  a response.
- [x] [Signed GET regressions](../crates/server-http/src/http/tests.rs)
  cover IAM user ARNs stored as bucket owners under BucketOwnerEnforced and
  ObjectWriter. Cached and freshly loaded buckets compare the requested
  account ID with the account resolved from the stored principal. GET admits
  the requester once before reporting validation errors. An authenticated
  identity unsupported by the authorization adapter receives a generic 403
  at admission, including for malformed versions. Authentication and
  transport failures remain separate work.
- [x] [AWS wire tests](../crates/s3-tests/tests/versioning.rs) pin invalid
  version responses independently of the [renderer](../crates/server-http/src/http/response.rs).
  GET, version listing and UploadPartCopy echo decimal references such as
  `&#0;` and `&#1;` even though strict XML 1.0 parsers reject them.
  UploadPartCopy names `x-amz-copy-source`. CopyObject returns `InvalidRequest`
  without echoing the version. Both copy errors omit the XML declaration
  and retain the redacted `invalid_version_id` cause alongside the wire code.
- [x] Ordinary buffered and streaming PUT parse the write condition once at
  selection. Only a supported, nonempty predicate receives an execution ID.
  Authentication and route admission precede reporting a write-condition rejection.
  [Bucket policy tests](../crates/server-http/src/http/tests.rs) exercise
  authorization and execution with the same normalized If-Match and
  If-None-Match values in both modes.
  [Wire tests](../crates/server-http/src/http/serve/tests/error_contracts_write_conditions.rs)
  cover precedence, missing If-Match subjects and false preconditions.
- [x] [Ordinary PUT validation](../crates/server-http/src/http/contracts/put.rs)
  binds both body modes to their router-selected requests. GET and copy
  requests cannot enter the PUT validator. The rejection retains the request
  contract and diagnostic. The generic mapper no longer admits validation
  501s. SSE-KMS remains a local unsupported capability. Missing encryption
  providers can still produce 501 during coordinator execution.
- [x] [Conditional PUT wire tests](../crates/s3-tests/tests/conditional.rs)
  and [directory feature tests](../crates/s3-tests/tests/directory_bucket_features.rs)
  pin AWS responses. Repeated If-Match or If-None-Match returns
  InvalidRequest/400 even when the first value matches. Empty If-Match
  returns InvalidArgument/400. Neither receives an execution ID.
  For the competing cases tested, duplicates precede rename source, then
  write offset, renameObject and unsupported conditions. A conflicting pair
  of conditions wins over an invalid individual value. Unsupported If-Match
  wins over malformed Content-MD5, object lock, a single invalid redirect
  and incomplete SSE-C.
  The 501s have Cache-Control no-store, a Header or QueryParameter and both
  IDs without Resource. Condition errors also have additionalMessage.
  Standalone rename-source conditions allow an ordinary write.
- [x] [PUT checksum declarations and verification](../crates/server-http/src/http/contracts/put/checksums.rs)
  share one parsed claim in both modes. A write can have Content-MD5 and
  one inline or trailing checksum. The claim selects the hasher. Only a
  successful verification installs checksum metadata. Buffered commit
  consumes verified bytes. [Streaming commit](../crates/server-http/src/http/serve/put_body.rs)
  consumes the verified buffer or promoted session with its original context.
  The generic mapper no longer accepts duplicate checksum headers, digest
  mismatches, validation `InvalidRequestHostId` or PUT payload hash mismatches.
  Buffered payload checks run during authentication and streaming checks run
  at body completion. Both use the same [SHA-256 error XML](../crates/s3-tests/tests/headers.rs)
  without Resource. Presigned transport still
  uses `MalformedTrailerError`.
- [x] [PUT metadata](../crates/server-http/src/http/contracts/put/metadata.rs)
  uses the selected route for size checks, content parsing and checksum
  declarations. Authorization uses the parsed redirect. Content parsing
  cannot install unverified checksums. The scoped mapper no longer accepts
  generic header size, metadata size or redirect errors.
  [AWS comparisons](../crates/s3-tests/tests/object_crud.rs) cover the
  8 KiB header section and the two 2 KiB metadata limits. The section
  limit wins first, then user metadata, then system metadata, all before
  expected-owner mismatch. The [header size boundary](../guides/aws-compatibility.md#put-header-size-near-the-8-kib-limit)
  includes the target and field framing. Reserve 206 bytes for the
  observed overhead because AWS varies at the boundary.
  Count every field, remove one `x-amz-meta-` prefix per user field and
  measure user values after interpreting their octets as Latin-1.
  [User metadata](../crates/server-core/src/metadata_blob.rs) decodes
  RFC 2047 words after sizing, then joins repeated values with commas.
  Independently padded Base64 groups share a single charset conversion.
  Q decoding stops at `=-1`. For nonempty words that yield no bytes,
  unsupported charsets take precedence over the empty result. Both
  rejections preserve the object in both PUT modes. [Readback tests](../crates/s3-tests/tests/object_crud.rs)
  cover distinct ASCII and US-ASCII decoding and malformed UTF-16 pairs.
  [User metadata v2](../guides/storage-format-ledger.md#user-metadata-v2)
  stores decoded Unicode. [GET and HEAD](../guides/aws-compatibility.md#user-metadata-size-and-readback)
  choose the response representation, including line breaks and distinct
  handling of UTF-16 word boundaries. Content headers use the first value.
  Omit empty Content-Encoding on readback. Both PUT modes reject oversized
  Unicode and header sections without overwriting a readable object.
  Duplicate redirects follow duplicate conditions and precede unsupported
  conditions. Trailer declarations precede user metadata decoding,
  followed by redirect value checks, then
  storage class validation, then inline checksums and tags.
  `InvalidStorageClass` echoes the submitted class in `StorageClassRequested`
  or the second value for duplicate fields. [Both body modes](../crates/server-http/src/http/serve/tests/error_contracts_metadata.rs)
  preserve existing data on rejection. [Storage tiers](../guides/aws-compatibility.md#17-putobject-storage-classes)
  remain a separate compatibility gap.
- [x] [PUT ACL validation](../crates/server-http/src/http/contracts/put/acl.rs)
  handles both body modes. Inline tag errors precede ACL syntax errors.
  Mixed canned and explicit grants precede individual grant errors. Invalid
  grants precede ordinary encryption value errors. The raw mapper no longer
  permits PUT `InvalidArgument` at validation. [Both modes](../crates/server-http/src/http/serve/tests/error_contracts_acl.rs)
  preserve existing data and keep rejected values out of diagnostics.
  [AWS comparisons](../crates/s3-tests/tests/object_crud_acl.rs) cover exact
  errors including email grantees, repeated fields in policy conditions,
  owner enforcement and [LogDelivery grants](../guides/storage-format-ledger.md#logdelivery-acl-grants).
  The [ACL carrier](../guides/aws-compatibility.md#3-bucket-logging-is-not-implemented)
  preserves repeated explicit grants for both owner enforcement and readback.
  Validate each complete field before applying the cumulative 100-grant
  limit. Both modes reject non-ASCII whitespace in grant syntax, echo the
  Latin-1 interpretation of header octets and enforce bucket controls on
  the anonymous canonical ID. Regressions cover preservation of the original
  object, anonymous access and denial for unrelated signed callers.
  The [ownership transition test](../crates/s3-tests/tests/ownership.rs)
  verifies that BucketOwnerEnforced suspends both anonymous GET and
  GetObjectAcl grants and ObjectWriter restores them.
  The create command publishes all four bucket public access controls
  atomically with the bucket. [AWS comparisons](../crates/s3-tests/tests/public_access_block.rs)
  check those defaults in each ownership mode.
- [x] [Inline object tags](../crates/server-http/src/http/xml.rs) use the
  first `x-amz-tagging` field. PUT binds the parsed tags to the write or
  carries a request-bound rejection. Only the XML renderer receives rejected
  values. Diagnostics identify the failure without retaining the tag text.
  Neither generic tag error remains in the scoped mapper.
  [AWS comparisons](../crates/s3-tests/tests/tagging.rs) cover field splitting,
  decoded key collisions, invalid UTF-8, exact error documents and readback.
  A truncated surrogate prefix decodes as one replacement character before
  checking duplicates. GetObjectTagging emits `<TagSet/>` for absent or
  empty tags and hexadecimal references for supplementary characters.
  Canonical storage retains paired tags and literal characters.
  Metadata limits and redirect errors precede tag validation. Malformed
  declarations precede individual tag errors, which precede the ten-tag
  limit (`BadRequest`). Tags precede invalid canned ACLs and unsupported
  managed encryption methods.
  [Both body modes](../crates/server-http/src/http/serve/tests/error_contracts_tags.rs)
  preserve the existing object on rejection. [Stored tags](../guides/storage-format-ledger.md#object-and-bucket-tag-validation)
  distinguish the literal object prefix `aws:` from the case-insensitive
  bucket restriction.

  **[Known difference for competing invalid tags](../guides/aws-compatibility.md#16-competing-inline-tag-errors).** After header structure
  and decoded duplicates have been checked, report the first invalid tag
  in request order. For `z=%23&a=%23` this names `z`, while AWS named `a`.
  For `a=%23&aws:k=v` this reports the invalid value while AWS named the
  reserved key. Live probes found behavior consistent with Java hash table
  iteration, including insertion order for ordinary collisions, changes at
  13 and 25 entries, and earlier changes with concentrated collisions.
  We deliberately avoid reproducing those implementation details. This
  choice affects the diagnostic fields and message when several tags fail.
  All such writes are rejected.

- [x] [PUT Object Lock](../crates/server-http/src/http/object_lock.rs) carries a
  parsed declaration or a typed rejection through authorization. Expected
  owner mismatches precede Object Lock header errors. Invalid canned ACLs precede
  unsupported encryption methods. Access and ACL checks precede reporting a lock rejection. [AWS comparisons](../crates/s3-tests/tests/object_lock.rs)
  cover competing checksum, encryption, redirect, tagging and ACL errors.
  Duplicate date, mode and legal hold headers precede pairing, legal hold
  value, date and mode validation in that order. Expired dates precede
  missing bucket configuration. Explicit legal hold (including OFF), explicit
  retention and bucket default retention require a client checksum even on an
  empty body. Recheck the declaration against the publication snapshot so
  enabling a default during upload cannot publish an unchecked object.
  [Storage and RPC formats](../guides/storage-format-ledger.md#object-lock-deadlines-in-milliseconds)
  preserve milliseconds for retention reads, updates and deletion protection.
  PUT headers accept signed extended years. PutObjectRetention XML rejects
  leading plus signs and accepts unsigned extended years. XML normalizes
  calendar, time and offset overflow before range and expiry checks. The
  same 23:59:60 input reads back as the next midnight for XML and 23:59:59
  for an ordinary PUT header. Retention values must fit positive signed
  64-bit milliseconds before mutation construction.
  Rejected updates preserve the previous deadline.
  [Both body modes](../crates/server-http/src/http/serve/tests/error_contracts_object_lock.rs)
  preserve the existing object on rejection. AWS returns InternalError at
  2^31 minutes of retention. The local HTTP tests cover this response because
  the shared integration harness treats all 500s as fatal. A commit-time
  expiry echoes the submitted date and keeps its execution stage.
- [x] [AWS checksum cases](../crates/s3-tests/tests/checksums.rs) and
  [trailer cases](../crates/s3-tests/tests/chunked.rs) distinguish declaration
  errors from digest mismatches. Unsupported conditions precede checksum
  declarations in the tested combinations. Malformed Content-MD5 wins over
  invalid inline checksums without a trailer. With a trailer, a conflicting
  inline declaration is checked first. Bucket lock configuration precedes the
  retention checksum requirement. Missing or malformed trailers precede MD5
  mismatches. MD5 mismatches precede other mismatches. Repeated Content-MD5
  uses the first value and repeated body trailers use the last. Duplicate
  inline headers take precedence over multiple algorithms. A repeated
  x-amz-trailer wins over malformed Content-MD5, which wins over a repeated
  x-amz-sdk-checksum-algorithm.
  Empty trailer declarations and trailing empty entries are ignored.
  Unsupported names precede multiple-checksum errors. Only signed trailer
  verification consumes x-amz-trailer-signature. In unsigned mode it causes
  MalformedTrailerError before either direct or promoted publication.
  [HTTP regressions](../crates/server-http/src/http/serve/tests/error_contracts_checksums.rs)
  check stages, IDs, preservation of the original object and session cleanup.
- [x] [Read and write evaluators](../crates/server-core/src/conditional/evaluation.rs)
  have distinct rejection types. The scoped mapper consumes the evaluated
  304, 404 or 412 with its payload in one match. It verifies the original
  execution, subject, version and predicate before rendering.
- [x] [Ordinary PUT conflict evidence](../crates/server-core/src/error/execution.rs)
  is created inside the direct commit and stream finalization wrappers.
  Each obtains the target from the [storage authority](../crates/storage/src/cluster/operation_routes.rs),
  checks the predicate in the snapshot callback and classifies only that
  call's failure. A detached failure cannot acquire a conditional execution.
  A scoped 409 requires publication exclusion, observed mutation and the
  original conditional execution. Optimistic invalidation alone remains an
  internal failure even with a valid conditional execution.
  [Mutation tests](../crates/server-http/src/http/serve/tests/error_contracts_mutation.rs)
  cover direct and durable writes and replay against a later request for the
  same key and condition. The mapper checks execution identity at runtime.
- [x] Trace ordinary PUT lock expiry and retry exhaustion through local and
  remote storage. [Lock admission](../crates/storage/src/storage_node_server/admission.rs)
  and [PG operations](../crates/storage/src/storage_node_server/session.rs)
  report expiry with the existing deadline reply. The
  [client](../crates/storage/src/node_client.rs) distinguishes an explicit node
  deadline from generic contention and from a lost reply after dispatch.
  [HTTP tests](../crates/server-http/src/http/serve/tests/error_contracts_pressure.rs)
  cover a held Unix-socket node lock, buffered and streaming retry exhaustion,
  `SlowDown`/503 with `Retry-After`, cleanup and a subsequent conditional PUT.
  [Streaming finalization](../crates/storage/src/cluster/request_ops/multipart_operations.rs)
  preserves `MayHaveApplied` on pending installation. Both PUT paths check
  publication and exact command identity before interpreting a lost reply.
  [Unix RPC regressions](../crates/server-http/src/http/serve/tests/error_contracts_recovery.rs)
  discard a successful install reply. Streaming PUT returns 200 after completing
  the exact pending command or confirming another writer already published it.
  An expired confirmation returns opaque `InternalError`/500 and leaves the
  exact command and stream session for recovery. The tests count evaluation
  callbacks during preparation and reinspection. They allow retries before
  installation and require zero reevaluations after the lost reply.
  If publication races slot inspection, the [PUT owner](../crates/storage/src/cluster/payload_operations.rs)
  checks the acting set and primary log under the same primary critical
  section as the slot. Buffered cleanup requires a durable abandonment or
  proof that the log has not reached the candidate and installation is
  blocked by expiry or a disjoint owner of that index. Inconclusive evidence
  retains recovery ownership. Both body modes exercise a second writer
  completing the command between the first observation and the slot read,
  with GET checks before and after the original request returns.
  The [owning cluster](../crates/storage/src/cluster/core.rs) retains the PUT
  retry budget, publication knowledge and mutation observations in both
  deployments. RPC v41 would reduce node-originated
  `MetadataCommandRetryWorkExhausted` to contention. Review a separate protocol
  change before moving budget ownership onto a node.
- [x] Measure successful GET latency, throughput and admission lifetime with
  the [HTTP/1 observer](../crates/server-http/src/http/contracts/transport.rs)
  and first payload flush barrier. Keep both. The [measurements](#get-transport-cost)
  include concurrent requests and client cancellation.

Use the [acceptance checks](#acceptance-checks) before widening the migration.
The decision to keep a new type should be explainable by a specific invalid
construction it prevents or an ownership obligation it preserves.

#### GET transport cost

Keep the observer and flush barrier. In three local release runs on a Ryzen 7
255 with Rust 1.99.1, the median throughput at eight clients changed by −1.1%
for 4 KiB and +0.6% for 256 KiB against the untracked control. The direction
varied between runs. Replaying each captured response 50,000 times in 16 KiB
writes with a flush per write on a reused registry isolated framing and slot
bookkeeping at 0.49 and 0.67 µs per response respectively.

The [benchmark](../crates/server-http/src/http/contracts/transport/tests/get_cost.rs)
uses signed GETs, local storage, preflight, the synchronous reader and Hyper
over a 16 KiB in-memory connection per request. A 64 KiB read size exercises
single and multiple frames. These results exclude sockets and TLS. Both test
controls resume the reader on the next body poll. Plain bypasses tracking.
Observe retains framing and transport ownership. Production also requires
the first payload flush before the next read. The benchmark is opt-in through
`get-transport-bench` and is absent from the default test inventory.

Each cell gives the median across runs in **Plain / Observe / Production**
order. Each run rotates the modes over 12 measured rounds of 64 requests per
client after warmup. Client time ends at EOF or disconnect. Admission time
ends when a waiter reacquires the request permit.

| GET | Clients | Requests/s | Client p50 (µs) | Client p95 (µs) | Admission p50 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 4331 / 4321 / 4264 | 211 / 216 / 216 | 267 / 290 / 292 | 215 / 219 / 219 |
| 4 KiB | 8 | 6181 / 6113 / 6111 | 1231 / 1251 / 1241 | 1921 / 1969 / 1966 | 1237 / 1257 / 1245 |
| 256 KiB | 1 | 1992 / 2008 / 2033 | 383 / 390 / 383 | 1105 / 923 / 977 | 382 / 392 / 384 |
| 256 KiB | 8 | 4170 / 4192 / 4193 | 1870 / 1867 / 1855 | 2563 / 2568 / 2619 | 1796 / 1850 / 1837 |
| 256 KiB cancelled | 8 | 4129 / 4092 / 4069 | 1688 / 1702 / 1740 | 2422 / 2435 / 2715 | 1885 / 1897 / 1892 |

Disconnecting after 4096 wire bytes left a median 166 / 160 / 30 µs until
permit reacquisition. Total admission p50 was similar and p95 was higher
with the barrier (2762 / 2817 / 3006 µs). Keep the deterministic lifetime
tests as the correctness checks. Timing differences are workload dependent.

```sh
./scripts/bench-get-transport
```

### 3. Migrate the next operations by risk

Include the HTTP 200 embedded-error channel in **each** migration of
[CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html),
[UploadPartCopy](https://repost.aws/knowledge-center/s3-resolve-200-internalerror)
and [CompleteMultipartUpload](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html).
Each operation needs its own wire tests before its migration is complete.

1. Object and bucket tagging. Trace retry and conflict producers including
   legacy `is_slow_down` decisions. Require operation-specific evidence
   distinguishing `OperationAborted` from `SlowDown`.
2. DeleteObject. Cover conditional mutations, versioning and publication
   uncertainty.
3. CopyObject. Exercise source and destination conditions, precedence and
   HTTP 200 embedded failures.
4. CompleteMultipartUpload. Verify publication recovery, competing failures
   and which errors use pre-commit 4xx versus HTTP 200 embedded documents.
5. DeleteObjects. Distinguish whole-request failures from individual results,
   including partial success and quiet mode.
6. Extend to multipart creation, UploadPart, UploadPartCopy, abort, other
   metadata and ACL mutations, remaining reads and bucket operations, OPTIONS
   and POST Object. Include authentication, request-body and worker failures
   as each path moves. Keep STS, S3 Control and local endpoints separate.

For each change, take one production path from selection through its last
response or abort. Reuse types where the allowed outcomes are identical, add
the relevant wire and precedence tests, and delete that path's legacy handling.
The [inventory](#working-rendering-inventory) helps find cases. Growing a
standalone snapshot catalogue is outside the sequence.

## Effective Request Kind And Contract Selection

The dispatcher classifies the effective operation after routing, including
copy-source header presence. Before selection, use separate protocol outcomes
for admission, routing, parsing and body intake. Retain the selected operation
and the actual parsed conditions across buffered and streaming workers.

Give the owner of each transition a private constructor for the result it can
produce. Narrow shared semantic causes only at boundaries that have the required
facts. Do not let callers supply a stage tag, a renderer identity or a broader
error set. Use exhaustive matches so adding a cause or request kind requires a
decision by its consumers. Keep shared helpers independent of S3 wire codes.

## Rendering Boundaries

Keep raw S3 error construction private to the renderer, including access from
sibling HTTP modules. Map a typed outcome once to ordinary XML, headers only,
an item result or an embedded error. Preserve the exact status, message, XML
declaration, resource and argument fields, IDs, semantic headers and framing.
Once HTTP 200 is committed for copy, part copy or multipart completion, the
operation can still finish its open result body with success XML or an embedded
error. A committed GET body can only complete or abort. Neither state permits
replacing the HTTP status or appending a second document.

The compiler can restrict who constructs an outcome. It cannot determine which
bytes arrived, whether a condition holds, whether storage published a command
or when the transport flushed. Keep those observations and their diagnostics.
Genuine unexpected failures use opaque `InternalError` before commitment.
After commitment, use the operation's embedded channel where applicable and
still writable, otherwise terminate the stream. Remove debug panics and
production fallbacks whose sole purpose was to catch an impossible type combination.

## Smithy Baseline And AWS Extensions

Keep the pinned S3 model, offline manifest generator and applicability annotations
as test inputs. An empty modeled error set (for example DeleteObject) leaves
protocol and AWS behavior to be established independently. Preserve unsupported
capability annotations and the two protocol-only identities.

For a changed mapping, record the request facts and independently expected
status, headers, body and channel in an executable case. Distinguish local
framing or injected faults from observed AWS behavior. An AWS assertion that
accepts both 400 and 200 cannot establish the channel. Use the relevant selected
AWS test to resolve ambiguity. A reference to a test function is useful for
navigation but cannot prove what that function asserts.

## Stage-Bound Cause-To-Wire Matching

Use the [S3 error handling guide](../guides/s3-error-handling.md) when narrowing
internal results. A stale snapshot can require another inspection. A retryable
error alone says nothing about whether publication occurred.

**Resolve publication knowledge before mapping a write failure.** Preserve
the order in [the core execution mapper](../crates/server-core/src/error/execution.rs).
Pressure and competing mutation evidence can coexist with an uncertain outcome.

1. If the exact command is confirmed published, return its committed result.
   Never reevaluate its condition.
2. `OutcomeUnconfirmed` and `RecoveryOwned` take precedence over pressure,
   conflict and retry exhaustion. Preserve their distinct causes, exact-command
   recovery, reservations and cleanup ownership. For ordinary PUT retain the
   existing opaque `InternalError`/500 policy. Neither 409 nor 503 is admissible.
3. Only then consider the causes below. Ordinary PUT requires explicit
   `PublicationExcluded` plus matching conditional mutation evidence for 409.
   `Unspecified` proves neither exclusion nor permission to clean up. It can
   still accompany independently established pressure, such as admission failure.

| Evidence at the producer | Ordinary pre-commit result |
| --- | --- |
| Admission, queue, lock, capacity or retry-work exhaustion attributable to pressure | `SlowDown`/503, including pressure on conditional requests |
| Positively identified conflicting conditional mutation | `ConditionalRequestConflict`/409 where supported by this operation |
| Proven resource conflict with an operation-specific contract | `OperationAborted`/409 where supported, including applicable tagging cases. Do not manufacture this cause for ordinary PUT. |
| Evaluated false precondition | `PreconditionFailed`/412 or the applicable read result such as 304 |
| Corruption, invariant failure or unclassified transport, database or storage fault | Opaque `InternalError`/500 before commitment |

A stage alone cannot determine precedence. Where a prerequisite matters, let
its successful result enable the next operation or resolve competing candidates
together. Keep the AWS matrices for non-linear cases such as upload existence,
XML, part order, ETag, checksum, conditions and expected size on completion.

## Acceptance Checks

- **Type boundaries.** Use compile-fail cases at the relevant caller boundary
  to show that an unconditional write cannot produce a conditional conflict,
  GET cannot choose multipart XML, and a committed body cannot replace headers.
  Check that the intended type or visibility rule causes the failure. An
  inaccessible parent module alone proves little about sibling callers.
- **Request identity.** Compile-fail tests cover the production dispatch
  signature, streaming PUT target substitution and private request and response
  fields. The
  [conversion regressions](../crates/server-http/src/http/contracts/transport/tests/lifetime/conversion.rs)
  dispatch two missing-bucket GETs in reverse order and verify the complete
  404 documents after repeated close decisions. They check emitted lifecycle
  traces against intake under an unrelated ambient trace, including replacement
  errors, flush and cancellation. Verify that XML, HTTP headers and trace
  diagnostics agree for concurrent requests with distinct IDs.
- **Dispatch and wire.** Run through the real dispatcher with conditional and
  unconditional buffered PUT, streaming PUT including durable finalization,
  and GET. Cover malformed URI, protocol admission and STS separation. Check
  304, 400, 404, 409, 412, 503 and genuine 500 outcomes with literal headers
  and bodies, including HEAD suppression, CORS and a single close decision.
- **Embedded errors.** For each of CopyObject, UploadPartCopy and
  CompleteMultipartUpload, exercise a pre-commit failure, a successful 200
  and a 200 containing an error through the production HTTP path. Assert the
  status, headers and entire XML body independently for each case, before any
  retry. The [retry helper tests](../crates/s3-tests/src/helpers.rs) use
  synthetic responses and cannot establish what the server sends.
- **Mutation and recovery.** Exercise admission, lock and retry pressure,
  same-ETag competing generations, tag-only invalidation and physical faults.
  Verify original causes, readback, session and shard cleanup. For both PUT
  modes, test `OutcomeUnconfirmed` and `RecoveryOwned` separately with
  concurrent pressure or mutation evidence. Assert 500 and verify that the
  recovery owner retains reservations until authorized settlement. Check
  confirmed success without reevaluation. When publication is excluded,
  distinguish conditional conflict (409) from pressure (503).
  A 500 gives no guarantee that a write did not occur.
- **Lifetime.** Use deterministic barriers for unread-body rejection, worker
  panic, detached work, conversion failure, preflight corruption, partial GET
  delivery, verified EOF, cancellation and drop. For GET, preserve the barrier
  before subsequent reads until successful headers and nonempty payload have
  reached the transport and flushed. Check that admission and diagnostics survive
  through transport and worker completion. A committed GET failure must abort
  without a replacement status or XML body.
- **Validation.** Run the independent storage boundary check, relevant compile-fail
  doctests and focused regressions. Use only the relevant AWS tests for changed
  behavior. Finish with `cargo fmt --all -- --check`, then
  `cargo clippy --all-targets --all-features -- -D warnings`, then
  `cargo nextest run` under the repository's load and same-user rules.

## Completion Criteria

A path is migrated when its producer results and response ownership enforce the
relevant distinctions, the legacy route is gone for that path, and independent
tests cover observable outcomes and precedence. Report progress by operation,
body mode and channel, with any unverified AWS cases explicit.

The stream is complete when dispatch exhaustively covers every effective S3
kind and pre-operation path, all five response channels have dedicated tests,
and the last generic S3 error path and runtime permission table are removed.
The source scanner and response fingerprinting must be gone in slice 1.

## Existing Regression Tests

These tests exercise the current paths. Preserve the behavior as the interfaces
change. File names below are search hints, with the `error_contracts` suites
covering the production entry points.

| Source consumer group | Owner/profile/channel | Runtime evidence |
| --- | --- | --- |
| `route_buffered`, `buffered::Selected`, `SelectedPut`, dispatcher receipt, buffered `handle`/`put`/`get` | Actual effective PutObject/GetObject selection; checked Authentication/Admission/Validation/Execution; ordinary XML or checked empty 304 | `error_contracts{,_conditions,_write_conditions,_cors,_admission,_pressure,_mutation,_mutation_retry,_publication,_recovery,_shard_failures}.rs` |
| `route_streaming`, `StreamingPutRequest` and `serve` ordinary PUT preparation/session/append/finalize helpers | Selected ordinary PUT streaming body mode; preparation's checked Authentication/Admission/Validation consumers, RequestBody, Execution or actual Worker failure; ordinary XML | `error_contracts_{preparation,request_workers,stream_pressure,write_conditions,recovery,shard_failures}.rs` |
| `reject_managed_read_headers` and `get_validation_failed` | GET reports the first unsupported managed method even for repeated declarations. Standard InvalidArgument XML includes the declaration. | `error_contracts.rs` and the managed encryption request header cases in `object_crud.rs`, `object_attributes.rs` and `multipart.rs` |
| `mapped`/`execution` and source selectors | Private checked authority, retained cause/publication/evaluation; ordinary XML/empty 304, legacy compatibility separately bounded | contract tests plus the producer cases above; existing conditional/region/chunk AWS oracles remain compatibility evidence only |
| Priming, outgoing body/transport, conversion helpers | GetObject OutgoingPreflight versus irreversible CommittedBody; ordinary XML before commit, AbortStream after commit; ResponseConversion and intentional HEAD suppression distinct | `error_contracts_{workers,head}.rs`, `contracts/transport/tests/lifetime/{conversion,detached,request_worker}.rs` and transport tests |
| Preselection intake and buffered dispatcher route rejection | Neutral Protocol Admission/Routing/RequestParsing/RequestBody; explicit sources, ordinary XML; actual router classification is not an operation receipt | `error_contracts_{admission,protocol}.rs`; protocol tests run the actual production connection/handler and both final flush/cancel paths |
| Direct PUT owner and nested budget-returning helpers | Actual budget/observation retained; caller cleanup before exclusion/sticky mutation; uncertain or installed outcomes retain their exact-command owner | `error_contracts_{mutation_retry,abandonment,publication,recovery}.rs`, selected storage direct PUT/command recovery regressions |

## Working Rendering Inventory

The tables below are the **original 2026-10-28 discovery notes**. Use them to
find discriminators, rendering differences and cases for future migrations.
The first section of this plan gives current implementation status. Symbols
are relative to `crates/server-http/src/http/` unless stated otherwise.

### Effective operation discriminators

`router::route` owns method, path, raw query-key presence and `list-type=2`
selection, including precedence when several query keys are present. It validates
bucket names and decoded object keys before producing an operation. Failed routing
therefore needs a pre-operation protocol contract, not a guessed operation.

`S3Operation::effective_request_kind` in `operation.rs` exhaustively classifies
routed S3 operations. The remaining operation discriminators are **presence** of
`x-amz-copy-source` on routed PutObject and UploadPart. Empty and malformed values
still select CopyObject and UploadPartCopy; value parsing is validation, not
classification. Query-selected tagging, ACL, retention, and legal-hold operations
are not overridden by this header. UploadPart can be selected by `partNumber`
without `uploadId`, so missing-upload-ID errors retain the copy distinction.

Route aliases are explicit: ListObjectsV1 → ListObjects, bucket object-lock →
Get/PutObjectLockConfiguration, bucket public-access-block → Get/Put/DeletePublicAccessBlock,
and Get/PutBucketLifecycle → Get/PutBucketLifecycleConfiguration.

**POST Object is also protocol-only**, not just OPTIONS. It is the S3 REST
multipart/form-data browser upload surface and has no Smithy PostObject operation.
Both protocol-only identities carry AWS protocol-document references. These are
identity provenance only, not evidence for every allowed wire error.

Trusted endpoint routing (`route_service`) additionally selects S3 Control. STS is
selected by the trusted listener. Neither is an S3 Smithy operation and neither
should be silently put into the S3 error contract. Their existing dedicated
renderers must remain separate. Local debug endpoints are not S3 protocol surfaces.

### Rendering boundaries

| Boundary / symbols | Original exit | Behavior to consider |
| --- | --- | --- |
| `serve::handle`: request admission before routing | `error_with_ids(SlowDown)` | Pre-operation protocol/admission failure; cannot require an operation identity yet. |
| `serve::handle`: streaming route selection, request construction, chunked-mode parsing, body collection, worker join failure | Direct `error_with_ids`, generic InternalError fallback | Distinguish routing, validation, request-body, and internal worker failure. Retain service family where known. |
| `HttpFrontend::handle_s3_request` / `handle_service_request` in `mod.rs` | Route/auth errors, generic dispatch errors | Central contract-aware boundary; preserve region hints, CORS enrichment, request IDs and HEAD body suppression. |
| `handle_options_request` | Generic errors, forbidden, CORS-specific XML | Protocol-only preflight contract, including missing origin/method, missing bucket/config, unmatched rules. |
| `dispatch_routed_on_admitted_route` | Mostly `Result<S3Response, ServerError>` | Execution and validation failures currently share one result; stage evidence must originate at transitions, not at rendering. |
| Conditional branches in frontend dispatch | `not_modified`, `precondition_failed_with_ids`, delete-marker response/header amendments | Explicit headers-only / conditional shapes; not all non-success responses go through generic error rendering. |
| `dispatch_delete_objects` → `S3Response::delete_objects` → `xml::delete_objects_result_xml` | HTTP success with per-entry errors | Validate each item's cause and wire identity separately from whole-request failures; quiet mode does not suppress item errors. |
| CompleteMultipartUpload dispatch arm | `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` returned as Rust **Ok responses**, with HTTP 404/400 and chunked XML | Specialized pre-commit 4xx renderers that bypass the `Err` boundary, not errors embedded after successful HTTP headers. Preserve existing statuses, precedence matrix and framing. |
| CopyObject, UploadPartCopy and CompleteMultipartUpload embedded errors | The completion constructors above cover pre-commit 4xx only. | Implement and test the HTTP 200 error body separately for each operation. |
| `prepare_streaming_{post_object,put,part}` | ServerError returned to async serve workers | Bind effective identity and authoritative preparation/auth/validation stage before worker handoff. |
| `serve::handle_streaming_{post_object,put,part}`, `presigned_streaming_body_error`, session/append/ingest helpers | `error_response` / `internal_error_response` before response commit | Request-body, durable execution, policy/authentication and checksum failures need distinct stage ownership. |
| `finish_streaming_prepare_failure`, `finish_streaming_post_rejection`, `finish_streaming_rejection_bounded` | Render then bounded drain / connection-close selection | Preserve rejection response while retaining unread body; draining failure must not replace a selected error. |
| `finalize_streaming_{post_object,put,part}` | Final success or generic error | Execution result before committing HTTP headers, not committed-response streaming. |
| `s3_response_to_hyper` in `mod.rs` | GET read worker, internal response-building fallbacks | Response construction remains pre-commit; read-worker failures delivered to the response body are a separate channel. |
| `S3HyperBody::poll_frame` | Emits diagnostic and yields `Err(ServerError)` | Committed-response transport abort; never substitute an HTTP 500/XML body. |
| `S3HyperBody::drop`, read-worker channel closure | Completion/drop diagnostics and cancellation | Retain operation context until termination; distinguish successful EOF, worker failure and client cancellation. |
| `response_to_hyper_with_request_body`, lingering-close transport in `serve.rs` | Retains unread incoming body through response, then shuts down/drains socket | Transport lifecycle, not a new S3 renderer; preserve delivery of already selected response. |

### Raw constructors and exact-shape ownership

`response::S3Response::client_error_response_with_ids` is the large generic shape
selector. Public `error` and `error_with_ids` wrap it; public specialized constructors
bypass it. `client_error_message`, `ServerError::{s3_error_code,http_status}` in
`crates/server-core/src/error.rs`, and `xml.rs` together define public identity today.
Do not derive a future identity from code/status alone.

Specialized constructor families to bring behind the rendering module:

- `precondition_failed_with_ids`, `not_modified`,
  `head_delete_marker_method_not_allowed`, `head_bucket_region_redirect`;
- all `complete_multipart_*` error constructors listed above;
- `cors_bucket_not_found`, `cors_not_enabled`, `cors_request_not_allowed`,
  `forbidden`, `forbidden_with_ids`;
- DeleteObjects per-entry XML serialization;
- generic error XML helpers and exact-shape variants in `xml.rs`, including
  missing upload ID, copy range/preconditions, encryption context, argument fields,
  XML declaration differences, HostId/Resource omission, chunked versus fixed body.

Separate-service constructors: `s3_control_*`, `outer_empty_bad_request`, and
`sts_error`. Keep their service-specific behavior while removing any S3-family
fallback that loses service provenance. `sts.rs` has its own `into_response` path.

### Renderer and selector worklist

“Covered” records the specific serialization fixture available at the time.
A row can group several profiles with different causes, precedence or XML.
The five completion fixtures cover pre-commit errors only. The later GET abort
and PUT conflict tests are listed [above](#existing-regression-tests).

| Family / explicit selector or entrypoint | Original serialization evidence | Follow-up identified then |
| --- | --- | --- |
| `no_such_bucket_error_xml`; `no_such_key_error_xml` | Covered: ListObjectsV2 missing bucket only; pending: missing key/delete marker | Other bucket profiles; ObjectNotFound/DeleteMarkerHit and masking; runtime contracts |
| `invalid_argument_error_xml`, `_no_decl`, `invalid_part_number_error_xml` | Covered: ordinary/copy missing upload ID and invalid part numbers, PutObject SSE-C missing key/MD5 | InvalidArgumentValue, InvalidSseCustomerKeyMd5, MissingSseCustomerAlgorithm and every other argument/profile assignment |
| `put_multipart_upload_method_not_allowed_error_xml` | Covered: pre-operation missing partNumber 405 | Protocol context and Allow preservation |
| `no_such_upload_error_xml`; five `complete_multipart_{no_such_upload,malformed_xml,invalid_part,invalid_part_order,entity_too_small}` constructors/XML helpers | Covered in scoped fixtures | Remaining ordinary operation/profile assignments and all specialized dispatch exits; these are pre-commit 4xx |
| `error_xml_with_host_id` selector variants | Covered: InvalidRedirectLocation, selected InvalidRequestHostId initiation causes, MalformedXML, SSE-C blocked cause (special inline XML); pending: AnonymousApiAccessDenied, BlockPublicPolicyAccessDenied, generic AccessDenied/ObjectLockProtectedAccessDenied and auth access denial, InvalidPolicyDocument, IncompleteBody, MissingContentLength, MalformedTrailerError, IllegalVersioningConfiguration | Split every variant/profile even when helper/code is shared; close full body/header/provenance and runtime mapping |
| `error_xml_with_region`; WrongRegion inline shape | Pending | Header-credential region, WrongRegion and region-hint/header behavior |
| `error_xml_with_bucket_namespace`; `namespace_header_error_xml` | Covered: CreateBucket account/region mismatch, missing namespace header and two namespace-header conflicts | Other name/header/body profiles and validation ownership |
| `invalid_encryption_algorithm_error_xml` | Covered: PutObject wrong SSE-C algorithm | Other operations and profiles |
| `no_such_bucket_policy_error_xml`; `no_such_public_access_block_error_xml` | Covered: GetBucketPolicyStatus no policy; pending: public access block | Other policy profiles and missing-configuration contracts |
| `invalid_range_error_xml`; `upload_part_copy_invalid_range_error_xml` | Covered: GET unsatisfiable range and UploadPartCopy source range | Remaining range/profile assignments and precedence |
| `precondition_failed_error_xml`; `upload_part_copy_precondition_failed_error_xml`; `precondition_failed_with_ids`; `conditional_request_conflict_error_xml` | Covered: GET If-Match and UploadPartCopy source If-Match; pending: conditional conflict | Conditional/unconditional barriers and mutation profiles; aliases confer no permission |
| `not_modified` | Covered: GET If-None-Match 304 | Dispatcher-owned profile and headers-only channel enforcement |
| `key_too_long_error_xml`; `delete_objects_key_too_long_error_xml` | Covered: pre-operation PUT key length; pending: DeleteObjects shape | Route scope and per-entry versus whole-request assignments |
| `metadata_too_large_error_xml` | PUT user and system totals, repeated fields, redirect overflow, exact local max-first plus two accepted AWS orders | Generic metadata overflow and remaining request profiles |
| `request_header_section_too_large_error_xml`; MaxMessageLengthExceeded inline shape | Scoped buffered GET body-limit response covered with private producer evidence and exact XML | Header-section accounting and other operation profiles |
| ChecksumDigestMismatch, XAmzContentSHA256Mismatch and PresignedStreamingContentSHA256Mismatch inline shapes; DuplicateChecksumHeader | Ordinary PUT declarations and verification covered in both modes, including Content-MD5 and CRC32 wire fields; presigned streaming PUT raw-body hash mismatch has selected evidence and exact XML | Finish other signature and presigned transport selectors. Check other operations with their own migrations. |
| `complete_multipart_missing_part_checksum_error_xml`; `complete_multipart_checksum_header_invalid_error_xml` | Covered: scoped missing SHA256 part checksum/malformed header bodies | Exact external envelope/channel still unresolved (oracle accepts 400/200); runtime mapping |
| `complete_multipart_expected_size_header_invalid_error_xml`; `complete_multipart_if_none_match_not_implemented_error_xml`; CompleteMultipartTooManyParts, CompleteMultipartEmptyIfMatch, DeleteObjectEmptyIfMatch | Pending | Distinct messages/fields/profiles and precedence |
| `malformed_policy_error_xml`; `invalid_tag_error_xml`; InvalidTaggingHeader | Inline PUT covered | Policy and other tagging operations pending |
| `headers_not_signed_error_xml`; `presigned_request_expired_error_xml`; `request_not_yet_valid_error_xml`; `signature_does_not_match_error_xml`; `invalid_access_key_error_xml`; `invalid_token_error_xml`; `expired_token_error_xml` | Pending | UnsignedHeaders, PresignedRequestExpired, RequestNotYetValid, SignatureMismatch, UnknownAccessKey, UnexpectedSecurityToken and ExpiredSessionToken; auth stage and diagnostics |
| Auth MissingQueryParam/InvalidQueryParam, MalformedAuthComponents/MalformedSignedHeaders, InvalidHeaderCredentialService, DuplicateAuthorizationHeader, MultipleAuthMechanisms; query/scope region/service inline shapes | Pending | Every individual auth selector, request credential mode and semantic header/body field; no common-auth wildcard |
| InvalidManagedEncryptionReadHeader | GET validation and duplicate headers covered. Multipart completion KMS response pinned independently. | Migrate HEAD, object attributes, part copy and completion with their respective operations. |
| InvalidVersionId | GET validation, both copy error documents and the version listing marker covered. Bulk deletion retains per-object NoSuchVersion. | Migrate remaining version producers with their operations. |
| HeaderNotImplemented, QueryParameterNotImplemented | Ordinary PUT covered | Typed validation covers rename source, write offset, renameObject and unsupported conditions. Other operations still need their own evidence. |
| `invalid_chunk_size_error_xml`; UnsupportedStreamingToken; PresignedStreamingIncompleteBody | Streaming PUT short-chunk evidence and wire XML covered | Other body failure points and operation profiles, including UploadPart |
| PostPolicyAccessDenied, PostPolicyConditionAccessDenied, PostObjectNoAccessKeyPresented, PostObjectHeaderAuthUnsupported | Pending | REST POST Object protocol contract, policy/auth distinctions and streamed rejection |
| `cors_bucket_not_found`, `cors_not_enabled`, `cors_request_not_allowed`; `cors_preflight_error_xml` | Covered: three scoped ordinary S3 OPTIONS cases | Other requested methods/headers/paths, missing Origin/method, dispatcher ownership |
| `forbidden`, `forbidden_with_ids`; `head_delete_marker_method_not_allowed`, `head_bucket_region_redirect` | Pending | Alias ownership, empty/HEAD suppression, region and delete-marker amendments |
| `delete_objects` → `delete_objects_result_xml` per-entry serialization | Pending | Item cause/shape mapping, partial success, quiet mode; distinguish whole-request errors |
| Generic `client_error_response_with_ids` fallback → `error_xml`; wrappers `error`, `error_with_ids`, `client_error_message`, ServerError code/status methods | Pending | Enumerate every fallback ServerError/AuthError member and message/status subcase, including OperationAborted, SlowDown/Retry-After, sanitization and InternalError; eliminate permissive fallback on migrated paths |
| `s3_response_to_hyper`, S3HyperBody worker / `poll_frame` / `drop` | Pending | Pre-commit construction failures versus committed abort, EOF and cancellation identities/context |
| HTTP 200 embedded errors for CopyObject, UploadPartCopy and CompleteMultipartUpload | Pending | Check the full response for each operation before retries. The five pre-commit completion fixtures cover a different channel. |
| `s3_control_*`, `s3_control_error_xml`, `s3_control_signature_does_not_match_error_xml`, `outer_empty_bad_request`, `sts_error`, `sts::into_response`; local debug endpoints | Unsupported by S3 contract scope | Preserve dedicated service/protocol provenance and prevent S3 fallback; no claim that these services are unsupported |

## Historical Serialization Evidence

<details>
<summary>Original fixture scope and AWS observations from 2026-10-28</summary>

These notes preserve the qualifications on each observation. References to
future work here predate the implementation slices above.

- Added exhaustive route-to-effective-operation classification, explicit Smithy
  aliases, copy-source header refinement, and protocol references for OPTIONS and
  REST POST Object (which also has no Smithy operation).
- Added tests for unique Smithy names, copy-header presence including invalid/empty
  values, query-selected operation precedence, and protocol-only classification.
- Recorded the initial [working rendering inventory](#working-rendering-inventory),
  including specialized responses returned as `Ok`, per-entry errors and committed
  response aborts. No wire behavior changed.
- Imported the complete pinned S3 Smithy source with hash and upstream license,
  an offline generator, and the generated operation/error manifest under
  `crates/server-http/tests/fixtures/s3-smithy/`. Independent Rust tests recompute
  the manifest and prove every effective Smithy identity maps to a unique operation
  in the pinned service. No production dependency or runtime artifact was added.
- The manifest preserves missing status traits and empty error sets rather than
  inventing wire semantics. It contains all 112 modeled service operations,
  including unrouted ones; applicability is not inferred from membership.
- Annotated all 17 modeled errors attached to routed Smithy operations in
  `tests/fixtures/s3-smithy/applicability.json`: applicable cases retain profile
  qualifications, while archived-tier and append/session capabilities are
  explicitly unsupported. Tests require exact coverage without duplicate/stale
  entries and check source/test reference anchors. These are reviewed applicability
  claims, not AWS-oracle evidence or runtime contracts.
- Started the exact-renderer inventory with separate UploadPart and UploadPartCopy
  missing-uploadId shapes in `tests/fixtures/s3-error-renderers/`. Independent literal
  snapshots pin declaration/message/argument/resource/header differences and IDs;
  both existing relevant AWS oracle matrices passed. Local streaming framing is
  explicitly distinguished from oracle-verified semantics, and inventory identities
  are not yet the production `S3WireErrorKind` type.
- Extended the inventory with distinct ordinary/copy invalid-partNumber renderers,
  dynamic echoed argument templates and successful ordinary/copy AWS matrices.
  Shared tests pin all four shapes; separate local-only escaping/injection
  regressions do not claim AWS evidence for arbitrary rejected values.
- Added the missing-partNumber 405 renderer as an explicitly pre-operation protocol
  shape, not a Smithy or routed protocol-only operation. Tests render the actual
  route rejection, pin Allow/Method/ResourceType and full XML/ID semantics, and
  require both ordinary/copy oracle references. Both AWS part-number matrices
  passed again; no runtime contract or precedence enforcement is claimed.
- Added distinct ordinary and CompleteMultipartUpload NoSuchUpload renderer
  snapshots, scoped to the upload-ID matrix's wrong-key cases. The ordinary
  declaration-bearing shape covers AbortMultipartUpload/ListParts/UploadPart;
  completion's declaration-free shape is a specialized pre-commit HTTP 404, not a
  successful-response embedded error. Model membership (Abort only in this scope),
  IDs, channel/entrypoint and local escaping are checked; the AWS matrix passed.
- Added InvalidPart/InvalidPartOrder/EntityTooSmall completion constructor snapshots
  with distinct field sets, messages, quote normalization, decimal values and IDs.
  All three AWS shape tests passed, but accept either expected 400 or embedded-error
  200: inventory channel/status claims are explicitly local-constructor scoped,
  not proof of an observed/exhaustive AWS envelope. Successful-response embedded
  errors remain separate work. Multi-field literal expansion is non-recursive;
  injection/quote/numeric-extreme cases are local formatting checks only.
- Added declaration-bearing/declaration-free MalformedXML shapes, scoped to a
  missing-wrapper PutBucketTagging request and an active-upload malformed completion.
  A new tagging integration oracle checks full status/body/semantic headers (not
  just body fragments); it and the upload-ID matrix passed against AWS, with strict
  400 assertions for these cases. Local parser reasons never enter either body;
  generic MalformedXMLNoDecl equivalence is recorded as a local shape alias only,
  not an operation/channel assignment.
- Added cause-specific checksum shapes: inline CRC32 PutObject digest mismatch
  (BadDigest), missing SHA256 completion part checksum and malformed completion
  checksum header (distinct InvalidRequest messages). All three relevant AWS tests
  passed. The misleadingly named completion mismatch test sends a malformed header,
  so no completion BadDigest profile is inferred. Both completion tests accept
  400/200 envelopes; local ordinary-error rendering/channel and oracle-body claims
  remain separate. Local XML-text escaping and numeric-edge checks do not expand
  algorithm/header request profiles or error precedence.
- Added UploadPartCopy source-range InvalidArgument/400 and source-If-Match
  PreconditionFailed/412 shapes with exact argument/condition fields and casing.
  Both strict-status AWS shape tests passed. Local contrast tests keep them distinct
  from generic InvalidRange/416 and declaration-bearing PreconditionFailed, but do
  not claim runtime leak prevention. Copy-source classification and local escaping/
  numeric-edge checks do not expand CopyObject/other-condition/authorization profiles.
- Added GetObject conditional PreconditionFailed/412 and headers-only NotModified/304
  identities. The latter has an empty body and no serialized S3 code, plus exact
  ETag/Last-Modified/wire-ID headers. The strict 304/412 AWS conditional shape test
  passed. Local tests pin the generic/explicit 412 constructor alias, condition
  escaping, 304 no-stream/no-body conversion and literal date/ETag preservation,
  without claiming broader PUT/other-condition or unconditional allowed-error sets.
- Added GetObject unsatisfiable-range InvalidRange/416 with declaration-bearing
  XML, RangeRequested/ActualObjectSize and no Content-Range or Resource. The strict
  AWS range shape test passed for bytes=5000-6000 on a ten-byte object. Local
  snapshots pin full HTTP conversion, field escaping, numeric extremes and
  non-recursive marker handling; these do not expand parser/request profiles or
  establish range-versus-condition precedence. Inventory now has 20 identities
  (19 streaming XML shapes and one empty non-streaming 304).
- Added ListObjectsV2 missing-bucket NoSuchBucket/404 with declaration-bearing
  XML and BucketName, without Resource or region redirect headers. The strict AWS
  shape test passed for a fresh never-created bucket with list-type=2. Local tests
  pin complete HTTP conversion, supplied IDs, name escaping and opaque markers,
  and the specific modeled operation/error relationship. Neither shared constructor
  use nor model membership grants other operations/profiles this shape or proves
  precedence. Inventory now has 21 identities (20 streaming XML and one empty 304).
- Added PutObject oversized-key KeyTooLongError/400 with declaration-bearing XML,
  decimal Size/MaxSizeAllowed and no Resource or echoed key. The strict AWS shape
  test passed for a 1025-byte ASCII key and one-byte body. This is a pre-operation
  route-validation failure associated with a PutObject request, not a selected
  runtime operation context. Local tests pin the route rejection, full constructor
  response, numeric edges and the declaration distinction from DeleteObjects;
  they do not expand Unicode/other-operation profiles or enforce precedence.
  Inventory now has 22 identities (21 streaming XML shapes and one empty 304).
- Added GetBucketPolicyStatus NoSuchBucketPolicy/404 with declaration-bearing XML,
  BucketName and exact semantic headers, scoped to a newly created owned bucket
  without a policy. The strict AWS shape test passed. Local HTTP-conversion,
  supplied-ID, escaping and opaque-marker snapshots complement the oracle; the
  pinned model has no errors for this operation, so this is an observed extension,
  not evidence for GetBucketPolicy or broader missing-bucket/authorization profiles.
  Inventory now has 23 identities (22 streaming XML shapes and one empty 304).
- Added PutObject website-redirect system-metadata overflow MetadataTooLarge/400
  inventory. AWS probes exposed MaxSizeAllowed-before-Size ordering, unlike the
  historically passing Size-first expectation. With user approval, corrected the
  shared detailed renderer to MaxSizeAllowed first and kept the local snapshot
  exact; the external tests accept only these two adjacent-field orders, with
  all other body/header details strict. This is one local identity with two accepted
  external serializations, documented in guides/aws-compatibility.md. The scoped
  redirect header totals 2049 bytes including its name against a 2048-byte limit;
  local parser/constructor tests pin this cause, IDs, numeric edges and the
  generic-vs-detailed field-set distinction, not other profiles or precedence.
  Relevant user/system/redirect AWS checks cover the shared helper correction.
  Inventory now has 24 identities (23 streaming XML shapes and one empty 304).
- Added distinct PutObject SSE-C missing-key and missing-key-MD5 InvalidArgument/400
  identities. Both strict AWS shape tests passed for HTTPS requests to SSE-C-enabled
  owned buckets with AES256 and exactly the scoped key or MD5 header absent. Local
  snapshots pin full declaration-bearing XML, cause-specific messages, the shared
  ArgumentName (without ArgumentValue/Resource), semantic headers and supplied IDs.
  Field-completeness checks complement the constructor snapshots without claiming
  full parsing, transport/bucket-policy ordering or multi-invalid-input precedence.
  No blocked-SSE-C, wrong-algorithm, missing-algorithm or other-operation profiles
  are inferred. Inventory now has 26 identities (25 streaming XML and one empty 304).
- Added PutObject SSE-C wrong-algorithm InvalidEncryptionAlgorithmError/400,
  scoped to HTTPS PUT into an owned SSE-C-enabled bucket with customer-algorithm
  aws:kms and a valid test key/matching MD5. The strict AWS shape test passed.
  Independent literal snapshots pin declaration-bearing XML, fixed message,
  ArgumentName/ArgumentValue, no Resource, full semantic headers and two supplied
  ID pairs through HTTP conversion. Escaping, empty-value and marker-shaped-value
  cases are local constructor evidence only, not additional AWS request profiles.
  The error is absent from the pinned PutObject modeled errors; no missing-algorithm,
  blocked-SSE-C, other-operation or multi-invalid-input precedence is inferred.
  Inventory now has 27 identities (26 streaming XML and one empty 304).
- Added PutObject default-blocked SSE-C AccessDenied/403, scoped to HTTPS PUT
  into a newly created owned bucket with AES256 and a valid key/matching MD5.
  The strict-status AWS shape test passed; its caller-principal text is variable
  (`{any}`), not an oracle-pinned principal identity or syntax. Literal local
  snapshots pin the cause-specific Message, supplied principal/action/resource,
  declaration, no Resource/argument elements, exact semantic headers and two ID
  pairs through HTTP conversion. Local field escaping preserves Message quotes;
  empty/marker-shaped fields and generic AccessDenied contrast are constructor
  evidence only. Authorization-stage attribution follows the local coordinator
  blocked-encryption check, not an AWS ordering observation or runtime context.
  AccessDenied is absent from the pinned PutObject modeled errors; no other
  operation, explicit-block configuration or multi-invalid-input precedence is
  inferred. Inventory now has 28 identities (27 streaming XML and one empty 304).
- Added four CreateMultipartUpload InvalidRequest/400 checksum-configuration
  identities: CRC32 with invalid type INVALID, COMPOSITE without an algorithm,
  CRC64NVME/COMPOSITE and SHA256/FULL_OBJECT. Each strict AWS shape test passed
  for authenticated empty-body POST object?uploads into a newly created owned
  bucket. Independent literal snapshots pin the distinct fixed messages,
  declaration-bearing XML with HostId but no Resource/argument fields, exact
  semantic headers and two supplied ID pairs through HTTP conversion. The local
  dispatcher selects InvalidRequestHostId for these validation causes; constructor
  contrasts prevent treating Resource-bearing InvalidRequest as a shape alias.
  These are initiation-time ordinary 400s, not completion or embedded-result
  channels. InvalidRequest is absent from the pinned CreateMultipartUpload modeled
  errors. No other algorithm/type combination, body profile, precedence or runtime
  allowed-error set is inferred. Inventory now has 32 identities (31 streaming
  XML and one empty 304).
- Added CreateBucket MissingNamespaceHeader/400 for an authenticated create
  request with an account-regional name using the caller account/endpoint region
  suffix and no x-amz-bucket-namespace header. The existing oracle's regional
  create helper supplies the request body; its strict 400/full-body/semantic-header
  assertion passed on AWS and locally. Independent local literals pin the fixed
  Message and Header element, declaration, HostId, absence of Resource/HeaderValue
  and two supplied ID pairs through HTTP conversion. Local streaming/framing is
  not an AWS observation. The CreateBucket dispatcher calls parse_bucket_namespace,
  which selects this cause for a recognized account-regional name with the header
  absent; validation-stage attribution is local inspection, not runtime context or
  AWS ordering proof. The pinned CreateBucket/service modeled sets lack this
  specific code, not all errors. Other namespace causes, regions/body profiles,
  multi-invalid-input precedence and runtime allowed sets remain unassigned.
  Inventory now has 33 identities (32 streaming XML and one empty 304).
- Added two distinct CreateBucket InvalidNamespaceHeader/400 identities: ordinary
  name with x-amz-bucket-namespace=account-regional (bucket echoed in Header,
  no HeaderValue), and account-regional name with global (fixed Header=global,
  bucket echoed in HeaderValue). Both existing strict-400/full-body/semantic-header
  AWS oracles passed, using generated names and the regional create-body helper;
  the corresponding local endpoint tests passed too. Independent literal snapshots
  pin their different fixed messages, declaration, HostId, no Resource, exact
  semantic headers and two supplied ID pairs through HTTP conversion. Escaping,
  empty values and marker-shaped echoed names are local constructor checks only,
  not valid-name AWS profiles or dispatch proof. Local validation attribution
  follows validate_create_bucket_namespace for the ordinary-name/account-regional
  cause and parse_bucket_namespace for the account-regional-name/global cause;
  this is not runtime stage enforcement or AWS ordering evidence. The pinned
  CreateBucket/service modeled sets lack InvalidNamespaceHeader specifically.
  Other namespace causes, regions/body profiles, multi-invalid-input precedence
  and runtime allowed sets remain unassigned. Inventory now has 35 identities
  (34 streaming XML and one empty 304).
- Added two CreateBucket InvalidBucketNamespace/400 identities, for mismatched
  account and region suffixes with x-amz-bucket-namespace=account-regional. The
  scoped existing AWS oracles passed strict 400/full-body/semantic-header assertions:
  generated names use the alternate account/endpoint region for the account case,
  and caller account/wrong region for the region case, with the regional create-body
  helper. The two local endpoint tests passed as well. Independent literal
  snapshots pin the distinct Message templates and echoed BucketNamespace,
  declaration, HostId, no Resource/Header/HeaderValue, exact semantic headers and
  two supplied ID pairs through HTTP conversion. Sample account/region/name values
  are supplied locally, not fixed AWS oracle values or proof of coordinator message
  composition. Local empty/escaped/marker-shaped inputs are constructor evidence
  only; this specialized renderer field-escapes both Message and BucketNamespace
  (double quotes escaped, apostrophes preserved), unlike text-escaping renderers.
  Validation attribution follows local validate_create_bucket_namespace inspection,
  not AWS precedence or runtime context/enforcement. InvalidBucketNamespace is
  specifically absent from the pinned CreateBucket/service modeled errors. The
  separate cross-account existing/missing-name masking test is not assigned to
  these profiles; other regions/body profiles, multi-invalid-input precedence and
  runtime allowed sets remain unassigned. Inventory now has 37 identities
  (36 streaming XML and one empty 304).
- Added three ordinary S3 protocol-only CorsPreflight AccessForbidden/403
  identities: missing bucket, CORS not enabled, and request not allowed. Independent
  complete literals pin each fixed Message (including AWS's `evalution` spelling),
  Method, ResourceType=BUCKET, declaration, HostId, no Resource, complete semantic
  headers and two supplied ID pairs through HTTP conversion. The existing scoped
  AWS oracles and local endpoint tests passed: unsigned bucket OPTIONS with
  Origin=https://example.com and requested GET for existing/missing alternate-account
  account-regional names, and Origin=http://other.com/requested GET against a bucket
  allowing http://example.com/GET for the converged no-origin-match case. These
  are not evidence for every no-rule-match cause, other requested methods, object
  paths, other naming/existence profiles, or absent required headers. Empty,
  escaped and marker-shaped Method values and PUT are local constructor evidence
  only; Method uses field escaping (double quotes escaped, apostrophes preserved).
  Streaming/no-Content-Length remains local evidence. Local handle_options_request
  branch inspection attributes these constructors to protocol preflight; snapshots
  and classification do not prove dispatch selection, precedence or runtime allowed
  sets. CorsPreflight is protocol-only, not an empty Smithy operation error set.
  The separate S3 Control renderer, missing-Origin/method paths, actual-response
  CORS decoration and runtime enforcement remain outside this slice. Inventory now
  has 40 identities (39 streaming XML and one empty 304).
- Added PutObject InvalidRedirectLocation/400 for the existing signed PUT oracle
  with x-amz-website-redirect-location=docs/landing.html, body invalid-relative-body,
  an existing generated bucket and fixed key invalid-relative. The strict full-body/
  semantic-header AWS oracle and local endpoint test passed. An independent literal
  message and body template pin the prefix requirement, declaration, HostId, no
  Resource or echoed redirect, complete semantic headers and two supplied ID pairs
  through HTTP conversion. Local reason robustness cases prove Message text
  escaping (both quote types preserved), injection resistance and opaque marker
  handling, not additional AWS request profiles. Local parse_request_metadata /
  parse_website_redirect_location inspection attributes this to validation; neither
  constructor snapshots nor classification prove dispatch selection, precedence or
  runtime allowed sets. Streaming/no-Content-Length is local evidence. The specific
  error is absent from the pinned PutObject/service modeled sets, not proof that
  PutObject has no modeled errors. Unsupported-scheme, empty/header-byte failures,
  other operations and runtime enforcement remain unassigned. Inventory now has
  41 identities (40 streaming XML and one empty 304).

</details>
