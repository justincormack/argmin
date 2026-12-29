# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Planning and offline checks for a distributed S3 workload."""

from collections import Counter
import hashlib
import json
import re
import secrets

from _workload import merge, percentiles
from _workload_mutations import check_request_ids, validate_mutations


def split(total, clients, index):
    return total // clients + int(index < total % clients)


def member_for(dataset, endpoint, clients, index, namespace):
    # The first remainder clients each own one extra object.
    size, remainder = divmod(dataset["objects"], clients)
    start = index * size + min(index, remainder)
    return dict(namespace=namespace, payload_range=dict(seed=dataset["seed"], start=start),
                dataset=dict(dataset, region="us-east-1", endpoint=endpoint,
                             objects=split(dataset["objects"], clients, index),
                             seed=dataset["seed"] ^ index))


def assign(dataset, endpoints):
    if set(dataset) != {"seed", "bucket", "objects", "object_bytes"}:
        raise ValueError("expected bucket, seed, objects and object_bytes")
    n = len(endpoints)
    if not (type(dataset["objects"]) is int and n <= dataset["objects"] <= 1_000_000
            and type(dataset["seed"]) is int and 0 <= dataset["seed"] < 2**64
            and type(dataset["object_bytes"]) is int and 1 <= dataset["object_bytes"] <= 16*1024*1024
            and re.fullmatch(r"[a-z0-9.-]+", dataset["bucket"])):
        raise ValueError("invalid aggregate dataset or too few objects")
    prefix = "workload-v1-" + secrets.token_hex(12)
    return [member_for(dataset, endpoint, n, i, prefix + f"{i:08x}")
            for i, endpoint in enumerate(endpoints)]


def validate_plan(plan, cluster_id, endpoints):
    members = plan["members"]
    if plan["cluster_id"] != cluster_id or not 1 <= len(members) <= len(endpoints):
        raise ValueError("cluster or client count mismatch")
    prefixes = set()
    for i, member in enumerate(members):
        prefix = member["namespace"]
        if prefix in prefixes or not re.fullmatch(r"workload-v1-[0-9a-f]{32}", prefix):
            raise ValueError("duplicate or invalid namespace")
        prefixes.add(prefix)
        if member != member_for(plan["dataset"], endpoints[i], len(members), i, prefix):
            raise ValueError("dataset, payload range or endpoint mismatch")


def partition(schedule, plan, index, start):
    if "partition" in schedule or not schedule.get("sample_ms"):
        raise ValueError("supply an unpartitioned schedule with sample_ms")
    n = len(plan["members"])
    if sum(p["arrivals"] for p in schedule["phases"]) < n:
        raise ValueError("not enough arrivals to exercise all clients")
    concurrency = split(schedule["concurrency"], n, index)
    if not 1 <= concurrency <= plan["members"][index]["dataset"]["objects"]:
        raise ValueError("allocate at least one worker per host and one object per worker")
    cap = schedule.get("max_payload_bytes_per_second")
    if cap is not None:
        cap = split(cap, n, index)
        if cap < 1:
            raise ValueError("bandwidth cap too low to split")
    if not 1 <= schedule["max_seconds"] <= 86400:
        raise ValueError("invalid deadline")
    return dict(schedule, concurrency=concurrency, max_payload_bytes_per_second=cap,
                partition=dict(index=index, clients=n, start_unix_us=start, mix_seed=plan["dataset"]["seed"]))


def clock_sample(before_us, after_us, elapsed_us, remote_us):
    if after_us < before_us or abs(after_us - before_us - elapsed_us) > 1000:
        raise ValueError("coordinator clock stepped during probe")
    return dict(offset_us=remote_us - (before_us + after_us)//2,
                uncertainty_us=(after_us - before_us + 1)//2 + 1)


def check_clocks(probes, tolerance):
    # Include the coordinator. Every pair of plausible clock offsets must fit.
    lo = min([0] + [p["offset_us"] - p["uncertainty_us"] for p in probes])
    hi = max([0] + [p["offset_us"] + p["uncertainty_us"] for p in probes])
    if hi - lo > tolerance:
        raise ValueError(f"clock spread including uncertainty {hi-lo} us exceeds {tolerance} us")
    return hi - lo


def host_samples(evidence, summary, index):
    """Check the remote observer's identity before attributing any replica counts."""
    machine = summary["hosts"][index]["machine"]
    if (not isinstance(evidence, dict) or evidence.get("machine") != machine
            or evidence.get("cluster_sha256") != summary["cluster_sha256"]
            or evidence.get("start_unix_us") != summary["start_unix_us"]):
        raise ValueError(f"wrong or missing observer identity for host {index}")
    rows = evidence.get("samples")
    if not isinstance(rows, list) or not rows or any("error" in row for row in rows):
        raise ValueError(f"incomplete host samples on host {index}")
    return rows


def sample_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


def validate_report(report, member, config, tolerance):
    if report["manifest"] != member or report["config"] != config:
        raise ValueError("wrong manifest, client or run")
    validate_mutations(report, member, config)
    timeline = report["timeline"]
    part = config["partition"]
    interval = config["sample_ms"] * 1000
    if (timeline["interval_ms"] != config["sample_ms"]
            or len(timeline["bins"]) < (report["elapsed_us"] + interval - 1)//interval):
        raise ValueError("wrong schedule or missing timeline")
    drift = timeline["end_unix_us"] - timeline["start_unix_us"] - report["elapsed_us"]
    if (abs(timeline["start_unix_us"] - part["start_unix_us"]) + timeline["start_uncertainty_us"] > tolerance
            or abs(drift) + timeline["start_uncertainty_us"] + timeline["end_uncertainty_us"] > tolerance):
        raise ValueError("late start or clock step")
    base = 0
    offset = 0
    expected_bins = Counter()
    for spec, phase in zip(config["phases"], report["phases"], strict=True):
        end = base + spec["arrivals"]
        expected = (split(end, part["clients"], part["index"]) -
                    split(base, part["clients"], part["index"]))
        missed = sum(phase["missed_" + key] for key in ("late", "busy", "bandwidth", "no_live_key"))
        if (phase["name"] != spec["name"] or phase["offset_ms"] != offset
                or phase["scheduled"] != expected or phase["completed"] + missed != expected
                or phase["dispatched"] != phase["completed"]):
            raise ValueError("partition accounting mismatch")
        duration = spec["duration_ms"]
        ms = config["sample_ms"]
        previous = split(base, part["clients"], part["index"])
        for i in range(offset//ms, (offset + duration + ms - 1)//ms):
            covered = min((i+1)*ms - offset, duration)
            due = (covered * spec["arrivals"] + duration - 1)//duration
            assigned = split(base + due, part["clients"], part["index"])
            expected_bins[i] += assigned - previous
            previous = assigned
        base = end
        offset += duration
    if report["elapsed_us"] < offset * 1000:
        raise ValueError("truncated run")
    for i, row in enumerate(timeline["bins"]):
        if row["scheduled"] != expected_bins[i]:
            raise ValueError("wrong arrival bin")
    if sum(b["missed"] for b in timeline["bins"]) != sum(p["scheduled"] - p["dispatched"] for p in report["phases"]):
        raise ValueError("wrong missed count")
    for key in ("scheduled", "completed", "dispatched", "failed"):
        if sum(b[key] for b in timeline["bins"]) != sum(p[key] for p in report["phases"]):
            raise ValueError("incomplete timeline")


def combined(rows):
    result = {k: sum(row[k] for row in rows) for k in ("scheduled", "dispatched", "completed", "failed")}
    hist = Counter()
    errors = Counter()
    payload = 0
    for row in rows:
        hist.update({int(k): v for k, v in row["scheduled_to_completion_us"].items()})
        for stats in row["operations"].values():
            errors.update(stats["errors"])
            payload += stats["payload_bytes"]
    result.update(action_us=percentiles(hist), operations=merge(rows), errors=dict(errors), payload_bytes=payload)
    return result


def aggregate(reports, schedule, clients):
    if set(reports) != set(range(clients)):
        raise ValueError("lost client report")
    if "mutation_run" in schedule:
        check_request_ids(reports.values())
    phases = []
    for i, spec in enumerate(schedule["phases"]):
        phase = combined([r["phases"][i] for r in reports.values()])
        if phase["scheduled"] != spec["arrivals"]:
            raise ValueError("aggregate arrival count mismatch")
        phase.update(name=spec["name"], missed=phase["scheduled"]-phase["dispatched"])
        phases.append(phase)
    timelines = [r["timeline"]["bins"] for r in reports.values()]
    bins = []
    for i in range(max(map(len, timelines))):
        rows = [t[i] for t in timelines if i < len(t)]
        # Misses belong to the due bin. Dispatches may fall into a later bin.
        bins.append(dict(combined(rows), offset_ms=i*schedule["sample_ms"],
                         missed=sum(row["missed"] for row in rows)))
    return dict(phases=phases, bins=bins)
