<!-- Copyright The Argmin Authors. -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Fixed-concurrency S3 workloads

`s3-workload` drives an existing S3 endpoint through the SDK. Use it to replay
a seeded mix of requests against Argmin and compare operation counts, payload
bytes and latency distributions. This is [slice 1 of the workload plan](../plans/production-workload-plan.md).
The client offers less traffic when responses slow down. Use these results for
functional checks and fixed-concurrency comparisons, not capacity limits.

## One run

Use a dedicated, existing test bucket that has never had versioning enabled.
Keep other writers, lifecycle rules and overlapping runs out of the dataset.
Use a trusted endpoint and trusted local files. The client sends signed
requests to the endpoint in the manifest. Use HTTPS outside isolated tests.

Build with `cargo build --release -p s3-tests --bin s3-workload`. Set
`ARGMIN_WORKLOAD_ACCESS_KEY` and `ARGMIN_WORKLOAD_SECRET_KEY` to test credentials
in the environment. For a private CA set `ARGMIN_WORKLOAD_CA` to its PEM path.
The principal needs GetBucketVersioning, ListBucket, GetObject, PutObject
and DeleteObject on the test bucket and objects as appropriate.

Save the dataset settings as `dataset.json`. This example allocates 64 MiB
of logical object data before storage overhead.

```json
{
  "endpoint": "https://localhost:19000",
  "region": "us-east-1",
  "bucket": "workload-test",
  "seed": 42,
  "objects": 1024,
  "object_bytes": 65536
}
```

Save the measurement settings as `run.json`.

```json
{
  "profile": "mixed",
  "concurrency": 8,
  "operations": 10000,
  "max_seconds": 300,
  "verify_every": 10
}
```

```bash
tool=target/release/s3-workload
"$tool" prepare dataset.json manifest.json
"$tool" run manifest.json run.json > mixed.json
"$tool" reset manifest.json
# Change the profile in run.json to read-heavy before the next measurement.
"$tool" run manifest.json run.json > read-heavy.json
"$tool" cleanup manifest.json
```

Run each command only after checking the previous result. Keep the manifest
until cleanup succeeds. Preparation writes a new local manifest exclusively,
claims a random prefix with a conditional ownership marker, fills the slots
and checks the listing. The marker contains the dataset settings. There are
no credentials in the manifest. The prefix changes on each preparation,
while payloads and worker choices depend on the seed.

Before each measurement the client checks the marker, key set and sizes.
Use `reset` to rewrite every slot after a deletion or interruption and before
matched comparisons. This restores logical contents. It can also warm caches
and create reclaim work. Record settling time and initial backlog separately.
After a failed mutation, establish its outcome before reusing the dataset.

Cleanup targets the exact numbered slots, then removes the marker. It leaves
the bucket and unrelated keys alone. Interrupted preparation after the marker
was written can be reset or cleaned up. Interrupted cleanup can be repeated
while the marker exists. If the marker is absent or differs, inspect the
namespace and manifest before further action. The tool refuses to infer
ownership from a prefix listing.

## Profiles and limits

| Profile | GET | HEAD | PUT | DELETE | LIST |
| --- | ---: | ---: | ---: | ---: | ---: |
| mixed | 50% | 15% | 20% | 5% | 10% |
| read-heavy | 80% | 10% | 5% | 2% | 3% |
| write-heavy | 10% | 5% | 70% | 10% | 5% |

These are selection probabilities. Each worker owns a disjoint set of slots,
chooses live keys uniformly and issues one request at a time. PUT fills a
vacant slot first, otherwise it overwrites a live key with the same seeded
bytes. A worker with no live keys issues a PUT. LIST requests the first page
of up to 100 keys across all workers. This slice uses one size, one bucket and
single-request uploads. It cannot distinguish stale generations with identical
contents.

The object count ranges from 1 to 1,000,000 with 1 byte to 16 MiB per object.
There must be at least one object and one operation per worker. Concurrency
ranges from 1 to 256 with at most 256 MiB of configured concurrent payloads.
Include SDK buffers and verification overhead when sizing the client.
Operations are split evenly across workers, up to one billion total.
`max_seconds` ranges from 1 to 86400 and applies only to measurement.
Preparation, reset and cleanup each issue one mutation per slot plus control
requests. Budget these separately.

## Reading the report

A run emits one JSON document on stdout. A nonzero exit means a preflight
failure, incomplete measurement or operation error. Preserve any report even
on failure. SDK retries are disabled. A failed mutation stops that worker.
Other workers finish their quotas within the time budget. The SDK timeout
defaults to 30 seconds via `S3_TEST_TIMEOUT_SECS`. Measured requests also have
a 30-second cap and share the remaining run deadline.

- `manifest` and `config` identify the dataset and requested run.
- `elapsed_us` includes worker setup and payload generation. Divide
  `completed` by elapsed seconds for attempted operations per second.
- Each entry in `operations` gives completed and successful counts, error
  counts by code, successful GET or PUT payload bytes and verified reads.
  Every GET is drained and length checked. Each worker compares its first
  GET and every `verify_every` reads thereafter with the seeded bytes. Set
  the interval to 1 for full verification.
- `latency_us` maps inclusive upper bounds in microseconds to counts for all
  outcomes. Sort the keys numerically and accumulate counts to the desired
  rank. The timer covers SDK dispatch through body consumption and comparison.
  It excludes payload generation. Merge counts before computing percentiles.
- `deleted_slots` counts known vacancies at worker exit. It cannot resolve
  ambiguous mutations.

Archive the report with the build revision, topology, client environment and
server metrics. Compare runs with equal starting conditions and sample counts.
