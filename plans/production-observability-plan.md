<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Production observability plan

> **Active** as of 2026-12-31. [Frontend recovery gauges](#first-implementation)
> are available over an [opt-in private socket](../guides/configuration.md#private-frontend-metrics) for
> [workload slice 8a](production-workload-plan.md#slice-8a-private-frontend-metrics).
> The [acceptance checks](#acceptance) passed. [Standalone](../guides/s3-workload.md#checking-standalone-publication-recovery)
> and [replicated](../guides/s3-workload.md#checking-replicated-publication-recovery)
> recovery now use the socket. [Matched release trials](production-workload-plan.md#private-metrics-and-recovery-cost)
> measured the cost of the listener, periodic scrapes and publication readers.

## Purpose and scope

Operators need to tell whether work is making progress, which limit is
binding and whether the service recovers when demand falls. Start with a
read-only local snapshot that remains available when S3 admission is full
or the control plane is unreachable. Use the same implementation in
production and in capacity experiments.

The [completed migration](completed/production-observability-migration-plan.md)
introduced bounded in-process telemetry. This plan defines what may leave
the process and how to obtain it. [Production logging](production-logging-plan.md)
covers events. Keep traces, flight recorders and incident-specific evidence
separate from routinely collected metrics.

## Security boundary

Follow the [threat model](../guides/threat_model.md#local-operational-metrics)
and the [original findings](../guides/security-findings-inventory.md#local-debug-endpoints).
The original routes ran before S3 authentication and admission. Loopback
can receive forwarded requests and local clients need not be operators.
Retain the release prohibition on `local-debug-endpoints`, including its
dump, checkpoint and metadata routes. Never mount management routes on
the S3 listener or forward this socket through a public proxy.

Use a separate pathname Unix socket per opted-in process. Initially trust
only the service account and administrators who control the host. Processes
sharing that UID share this authority. Use a dedicated service UID where
that distinction matters. S3 keys, bucket policies and cluster peer
credentials confer no metrics access.

The private directory and socket permissions are the primary access
control. On Linux, also check the connecting UID with
[`SO_PEERCRED`](https://man7.org/linux/man-pages/man7/unix.7.html) on
each accepted connection before reading HTTP or collecting metrics.
Reject a mismatch or lookup failure. This second check covers accidental
permission changes that allow another UID to connect. It cannot distinguish
two programs running as the service account or identify a caller behind
a trusted proxy. It checks credentials at connection time, so it cannot
prevent a trusted process from passing an open connection to another user.
Document equivalent checks or the filesystem-only trust model before
supporting other platforms. Socket inode permissions alone are not portable.

### Directory selection and lifecycle

| Deployment | Existing protection | Placement |
| --- | --- | --- |
| [Local UAT](../scripts/uat-s3-tests) | Validates or privately creates `$data_dir/sockets` for storage and control RPC | `--frontend-metrics` uses `obs-fe-1.sock` in that directory. |
| [Multihost UAT](../scripts/uat-multihost-raft) | Exclusively creates `$remote_run` with mode `0700`. Its `state-N` holds control state and its peers use TLS. | `--frontend-metrics` uses `$remote_run/obs/fe-N.sock` on host N. |
| Operator deployment | A frontend may have no local RPC listener or state directory. | Explicitly provision a private runtime directory such as `/run/argmin/frontend-1`. Reuse an RPC parent only when ownership, access and cleanup rules match. |

Reuse the directory, never a peer listener, protocol or credential file.
Do not place sockets in secret material, log or durable data directories.
Do not infer a path from a remote endpoint or a placeholder CLI argument.

The [control listener](../crates/argmin-s3/src/main.rs) checks ownership
and denies group and other permissions. The [storage listener](../crates/storage/src/storage_node_server/session.rs)
checks exact parent mode including special bits. Combine those properties
for diagnostics. Require an absolute path, a real service-owned `0700`
parent and trusted ancestors protected against replacement. Reject symlinks,
unsafe permissions, overlong names and collisions with other listeners.
Never change permissions on an existing directory to make it acceptable.

The [launcher helper](../scripts/_workload_socket_dir.py) walks directories
relative to open descriptors without following symlinks. It creates missing
directories privately. [Launcher tests](../scripts/_workload_socket_dir_test.py)
cover creation, reuse, rejection of an existing `0755` directory and an
untouched symlink target under a caller-supplied data directory.
Multihost provisioning records successful creation per host. The exit
trap checks the device, inode and full-resolution creation time before
removal to guard against accidental directory replacement.
A collision during provisioning leaves pre-existing directories intact,
including those on hosts the launcher has yet to reach.
[Explicit shutdown](../guides/testing.md) checks local and per-host
directory identities from the version 4 lifecycle record and preserves
the record on verification failure. A retry tolerates a directory already
removed from a trusted parent and checks any replacement again.

Bind within the private parent, restrict the socket to `0600` before
serving and check its identity at teardown. Serialize ownership across
startup, restart and cleanup. Never unlink a live listener, a non-socket
or a replacement. If stale ownership is uncertain, fail startup with a
bounded diagnostic. An explicitly configured bind failure must be visible.
There is no TCP fallback. Shutdown must bound outstanding scrapes.

## First implementation

The [in-process handle](../crates/server-http/src/http/serve/metrics.rs)
is opt-in through `ServeConfig::frontend_metrics`. Startup sends a weak
handle to the caller. A read after the serving pool disappears returns
`None`. The private listener collects the following 16
gauges without the debug renderer or any command samples.

| Name | Scope and unit |
| --- | --- |
| `http_METHOD_active`, `http_METHOD_waiting` | Requests holding and awaiting permits on this listener. METHOD is get, head, put, delete, post, options or other. |
| `inflight_requests` | Admitted requests across the process, including responses retaining a permit. |
| `metadata_command_recovery_flights_max` | Maximum registry size across current pool routes. Handles can share a registry. |

These are point observations. Admission is sampled before recovery to
observe a request handing work to a recovery flight. The samples alone
cannot prove quiescence. The collector still needs independent history
and confirmation. The snapshot uses nonblocking reads of admission
classes, current routes and recovery registries. If any source is busy
or poisoned, the entire reading is unavailable. Do not substitute zero,
skip a pool member or reuse a previous sample. The listener must report
unavailability explicitly and bound concurrent reads. Timing out a
blocking task alone would leave the underlying work running.

The [listener](../crates/argmin-s3/src/diagnostics.rs) uses a locked
`.owner` file with the socket device and inode. It requires both matching
identity and a refused connection before reclaiming crash residue. The
[process test](../crates/argmin-s3/tests/diagnostics_process.rs) restarts
on the same data with the socket absent, enabled, rebound, moved and
disabled. It also checks SIGTERM cleanup with a stalled client and
preservation of replacements for both files. The path is included only in the [v2 full configuration
fingerprint](../guides/storage-format-ledger.md), preserving durable
identity. No debug route or cluster credential is involved.

The [HTTP service](../crates/server-http/src/http/serve/metrics_http.rs)
has independent connection, buffer, header, response and time limits.
See [operator settings](../guides/configuration.md#private-frontend-metrics)
for scope, protocol and cleanup. HTTP 503 means the probe is unavailable.
No internal storage operation is requested by a scrape.

### Acceptance

On 2026-12-30 the [release check](../guides/s3-workload.md#checking-the-private-metrics-listener)
passed on ordinary and publication-audit builds. The [peer tests](../crates/argmin-s3/src/diagnostics.rs)
exercise credential checks separately from the filesystem denial.
The [recovery test](../crates/server-http/src/http/serve/tests/operational_metrics.rs)
holds PUTs on two independent serving pools and reads the HTTP responses
over Unix stream pairs. [Release observations](production-workload-plan.md#slice-8a-private-frontend-metrics)
cover the bound socket during live writes and loss of cluster services.
Keep these checks for future changes.

- Exercise ordinary release binaries without audit or debug features.
  Disabled means no listener. Verify a same-UID read. Test filesystem
  denial separately by showing that a different unprivileged UID cannot
  connect. Cover invalid parents, path substitution, duplicate starts,
  crash residue and shutdown races.
- Test the Linux accept path independently on an already connected socket.
  Inject a matching UID, a mismatched UID and a credential lookup error at
  the lookup boundary. Only the matching UID reaches the HTTP handler.
  For each denial assert connection closure, no metrics bytes and zero
  snapshot calls. Removing the peer check must fail these tests even if
  filesystem permissions are correct. Also exercise the real lookup on a
  connected socket with a known peer UID.
- Prove that signed, unsigned and proxy-forwarded S3 requests cannot reach
  metrics or debug handlers. Pin the original release build rejection.
  Seed sensitive strings and check successful and error responses against
  the schema and [redaction rules](../guides/observability-formatting.md).
- Saturate S3 admission and hold recovery work open. Observe nonzero gauges,
  then zero after release. Flood and trickle diagnostics requests, verify
  bounded resource use and continued S3 progress, and test loss of cluster
  connectivity. Document actual limits and deployment steps before rollout.
- Hand the socket to [slice 8b](production-workload-plan.md#slice-8b-release-recovery-evidence)
  for recovery verification and separate measurements of enabled and
  scraped cost. Keep SQL history readers and test mutation binding out of
  the operational interface.

## Subsequent production coverage

Extend the schema in small groups. Give each metric an owner, type, unit,
scope, reset semantics, sampling cost and a test against a known workload.
Keep dimensions finite. Distinguish missing data, stale data, process
restart and zero. A process snapshot does not establish cluster-wide idle.

| Operator question | Next signals |
| --- | --- |
| Why are clients slowing down? | Admission limits, occupancy, waiting time, denials by reason, SlowDown and other failures, useful completions and latency distributions. |
| Is work moving between queues? | Storage RPC pool and class capacity, saturation, timeout and wait counters, pending envelopes and metadata session contention. |
| Can maintenance keep up? | Eligible backlog and age, useful completion rate, deferrals, retries, discovery errors and last progress for reclaim, repair, lifecycle and movement. |
| Is the control plane progressing? | Local Raft role, commit and apply lag, checkpoint duration, heartbeat failures and lease headroom. |

Use the [feedback loop inventory](../guides/feedback-loops.md) to pair each
observed input with the effective limit, decision and subsequent progress.
Review [backpressure](production-backpressure-plan.md) against sustained
workload evidence before changing scheduling. Extend the private listener
to storage and control processes as their metrics become available.

Prefer a local exporter for routine fleet collection. A separate monitoring
UID needs an explicit access policy and its own directory without access to
RPC sockets or secrets. Before adding remote management, design operator
identity, authenticated transport, least-privilege authorization, rotation,
revocation, audit records and independent resource limits. Review privileged
diagnostics and administrative mutations separately. Preserve local access
during control-plane outages.
