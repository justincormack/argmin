# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Offline analysis for the single-host scheduled workload collector."""

from collections import Counter
import re

DEPTH = "object_payload_reclaim_outstanding_depth"
GAUGES = {
    "reclaim_worker_active", "reclaim_worker_completion_age_us",
    "reclaim_scan_in_pass", "reclaim_scan_next_pg",
    "reclaim_scan_progress_age_us", "reclaim_scan_due_in_us",
    DEPTH, "object_payload_reclaim_queue_depth", "reclaim_work_queue_depth",
    "request_admission_capacity", "inflight_requests", "storage_rpc_active_total",
    "background_work_active_total", "shard_repair_queue_depth",
    "shard_backfill_queue_depth",
}
SCAN_COUNTERS = {
    "reclaim_scan_" + name + "_total" for name in (
        "scanner_started", "admission_denied", "batch", "pg", "inspection_error", "busy_us", "route_refresh",
        "pass", "retry_required", "safety_started", "safety_finished")
}
COUNTERS = SCAN_COUNTERS | {
    "reclaim_worker_busy_us_total", "reclaim_worker_completed_total",
    "reclaim_worker_missing_root_total", "reclaim_worker_deferred_total",
    "reclaim_worker_recovery_retry_total", "reclaim_worker_other_retry_total",
    "reclaim_worker_failed_total", "reclaim_worker_cooldown_total",
    "shard_scavenger_pass_total", "shard_scavenger_physical_pg_total",
    "shard_scavenger_files_total", "shard_scavenger_scan_incomplete_total",
    "metadata_command_checkpoint_record_recorded_total", "metadata_command_checkpoint_record_failed_total",
    "request_admission_wait_total", "request_admission_wait_us_total",
    "request_admission_timeout_total", "storage_rpc_admission_wait_total",
    "storage_rpc_admission_timeout_total", "storage_rpc_admission_wait_us_total",
    "object_payload_reclaim_event_total", "slow_down_response_total",
    "storage_rpc_error_total", "background_work_finished_total",
}
EVENT = re.compile(r'object_payload_reclaim_event_by_pg_total\{pg_id="[0-9]+",event="([a-z_]+)"\}')
SCAN_EVENT = re.compile(r'object_payload_reclaim_durable_scan_by_pg_total\{pg_id="[0-9]+",outcome="([a-z_]+)"\}')
ADMISSION = re.compile(r'background_work_admission_by_class_total\{class="([a-z_]+)",event="([a-z_]+)"\}')


def parse_metrics(body):
    """Keep gauge names and collapse PG dimensions. Absent series stay absent."""
    metrics = {}
    for line in body.splitlines():
        fields = line.split()
        if len(fields) != 2:
            continue
        name, value = fields
        if name in GAUGES or name in COUNTERS:
            metrics[name] = int(value)
        elif match := EVENT.fullmatch(name):
            key = "reclaim_" + match[1]
            metrics[key] = metrics.get(key, 0) + int(value)
        elif match := SCAN_EVENT.fullmatch(name):
            key = "reclaim_discovery_" + match[1]
            metrics[key] = metrics.get(key, 0) + int(value)
        elif match := ADMISSION.fullmatch(name):
            metrics["background_" + match[1] + "_" + match[2]] = int(value)
    return metrics


def host_delta(previous, sample):
    """Keep counters in kernel units. Never subtract across a PID reuse."""
    old, new = previous["host"], sample["host"]
    elapsed = sample["mono_us"] - previous["mono_us"]
    result = {"elapsed_us": elapsed}
    for key in ("rx_bytes", "tx_bytes"):
        if new[key] >= old[key]:
            result[key] = new[key] - old[key]
    result["cpu_ticks"] = [b - a for a, b in zip(old["cpu_ticks"], new["cpu_ticks"])]
    if old["disk"] and new["disk"]:
        result["disk"] = {k: v - old["disk"][k] for k, v in new["disk"].items()
                          if k != "in_flight" and v >= old["disk"][k]}
    ticks = {}
    for name, process in dict(sample["clients"], server=sample["server"]).items():
        before = previous["server"] if name == "server" else previous["clients"].get(name)
        if before and process and before["identity"] == process["identity"]:
            ticks[name] = process["cpu_ticks"] - before["cpu_ticks"]
    result["process_cpu_ticks"] = ticks
    return result


def annotate(samples, interval_us):
    """Only subtract adjacent, comparable samples. Never bridge a gap."""
    previous = None
    last_server = None
    for sample in samples:
        issues = []
        sample["issues"] = issues
        sample["delta"] = {}
        current = sample["metrics"]
        if "host" in sample and sample["host"] is None:
            issues.append("missing_host")
        if not current:
            issues.append("missing_metrics")
        elif DEPTH not in current:
            issues.append("missing_reclaim_depth")
        if not sample["server"]:
            issues.append("missing_process")
        else:
            identity = sample["server"]["identity"]
            if last_server is not None and last_server != identity:
                issues.append("restart")
            last_server = identity
        if sample["uncertainty_us"] * 2 >= interval_us:
            issues.append("slow_sample")
        if previous is not None:
            elapsed = sample["mono_us"] - previous["mono_us"]
            if elapsed <= 0 or elapsed > interval_us * 1.5:
                issues.append("gap")
            if abs(sample["unix_us"] - previous["unix_us"] - elapsed) > 5000:
                issues.append("clock_step")
            if previous.get("host") and sample.get("host") and "gap" not in issues:
                sample["host_delta"] = host_delta(previous, sample)
            old = previous["metrics"]
            keys = (old.keys() & current.keys()) - GAUGES
            if any(current[k] < old[k] for k in keys):
                issues.append("counter_reset")
            if not issues and old and previous["server"] and previous["uncertainty_us"] * 2 < interval_us:
                sample["delta"] = {k: current[k] - old[k] for k in sorted(keys)}
                sample["delta_us"] = elapsed
        previous = sample


def percentiles(counts):
    """Histogram keys are inclusive upper bounds. Rank by merged counts."""
    total = sum(counts.values())
    result = {"samples": total}
    if total:
        seen = 0
        for upper, count in sorted(counts.items()):
            seen += count
            for name, permille in (("p50", 500), ("p95", 950), ("p99", 990), ("p99.9", 999)):
                if seen * 1000 >= total * permille:
                    result.setdefault(name, upper)
    return result


def merge(bins):
    histograms = {}
    for client in bins:
        for op, stats in client["operations"].items():
            for key in ("latency_us", "first_byte_us"):
                counts = histograms.setdefault(op, {}).setdefault(key, Counter())
                counts.update({int(k): v for k, v in stats[key].items()})
    return {op: {key: percentiles(counts) for key, counts in hist.items()}
            for op, hist in histograms.items()}


def join(report, samples, interference=None):
    timeline = report["timeline"]
    interval = timeline["interval_ms"] * 1000
    origin = timeline["start_unix_us"]
    drift = timeline["end_unix_us"] - origin - report["elapsed_us"]
    rows = []
    for i, client in enumerate(timeline["bins"]):
        start = i * interval
        phases = [p["name"] for p, spec in zip(report["phases"], report["config"]["phases"])
                  if p["offset_ms"] * 1000 < start + interval
                  and (p["offset_ms"] + spec["duration_ms"]) * 1000 > start]
        duration = min(interval, report["elapsed_us"] - start)
        rows.append({"offset_us": start, "duration_us": duration, "phases": phases,
                     "client": client, "samples": []})
    if interference:
        # Keep the original intervals. A partially overlapping histogram cannot
        # be split proportionally without inventing response times.
        other = interference["timeline"]
        shift = other["start_unix_us"] - origin
        for row in rows:
            left = row["offset_us"] - shift
            right = min(left + row["duration_us"], interference["elapsed_us"])
            if right <= max(0, left):
                row["interference_bins"] = []
                continue
            row["interference_bins"] = list(range(max(0, left // interval),
                                                  min(len(other["bins"]), -(-right // interval))))
    annotate(samples, interval // 2)
    for index, sample in enumerate(samples):
        offset = sample["unix_us"] - origin
        sample["offset_us"] = offset
        if 0 <= offset < report["elapsed_us"]:
            rows[offset // interval]["samples"].append(index)
    problems = Counter()
    if abs(drift) > 5000 or any("clock_step" in s["issues"] for s in samples):
        problems["clock_unreliable"] += 1
    for row in rows:
        if not row["samples"] and row["duration_us"] >= interval // 2:
            problems["missing_interval"] += 1
        for index in row["samples"]:
            problems.update(samples[index]["issues"])
    observed = [s for s in samples if 0 <= s["offset_us"] < report["elapsed_us"]]
    depths = [s["metrics"][DEPTH] for s in observed if DEPTH in s["metrics"]]
    # Each delta spans two adjacent samples. Filtering the end alone can
    # charge work from preparation or preflight to the foreground run.
    window_deltas = [after["delta"] for before, after in zip(samples, samples[1:])
                     if 0 <= before["offset_us"] < report["elapsed_us"]
                     and 0 <= after["offset_us"] < report["elapsed_us"]]

    def observed_delta(key):
        values = [d[key] for d in window_deltas if key in d]
        return sum(values) if values else None

    # A writer may outlive the foreground run. A later zero is not evidence
    # that the backlog drained within the measurement window.
    final = None
    if observed and report["elapsed_us"] - observed[-1]["offset_us"] <= interval:
        final = observed[-1]["metrics"].get(DEPTH)
    if final is None:
        problems["missing_final_depth"] += 1
    if interference:
        if not any(row["interference_bins"] for row in rows):
            problems["missing_interference_overlap"] += 1
        other_drift = other["end_unix_us"] - other["start_unix_us"] - interference["elapsed_us"]
        if abs(other_drift) > 5000:
            problems["interference_clock_unreliable"] += 1
    return {
        "clock_drift_us": drift, "issues": dict(problems), "bins": rows,
        "samples": samples, "percentiles_us": merge(timeline["bins"]),
        "peak_outstanding": max(depths, default=None),
        "final_outstanding": final,
        "observed_completion_delta": observed_delta("reclaim_completed"),
        "observed_reclaim_error_delta": observed_delta("reclaim_error"),
        "observed_pg_capacity_deferred_delta": observed_delta("reclaim_pg_capacity_deferred"),
    }


def phase_summary(report, result):
    """Use the phase's exact action histogram and samples within its time window."""
    lines = ["phase scheduled completed failed missed p99_action_us peak_outstanding last_outstanding"]
    for phase, spec in zip(report["phases"], report["config"]["phases"]):
        begin = phase["offset_ms"] * 1000
        end = begin + spec["duration_ms"] * 1000
        depths = [s["metrics"].get(DEPTH) for s in result["samples"]
                  if begin <= s["offset_us"] < end]
        peak = max((d for d in depths if d is not None), default=None)
        latency = percentiles({int(k): v for k, v in phase["scheduled_to_completion_us"].items()})
        fields = [phase["name"], phase["scheduled"], phase["completed"], phase["failed"],
                  phase["scheduled"] - phase["dispatched"], latency.get("p99"),
                  peak, depths[-1] if depths else None]
        lines.append(" ".join("NA" if f is None else str(f) for f in fields))
    return lines


def audit_progress(report, samples, minimum):
    """Bracket one whole traversal, even if the first sample caught a partial pass."""
    start = report["timeline"]["start_unix_us"]
    stop = start + report["elapsed_us"]
    keys = ("shard_scavenger_pass_total", "shard_scavenger_physical_pg_total",
            "shard_scavenger_files_total", "shard_scavenger_scan_incomplete_total")
    rows = [s for s in samples if start <= s["unix_us"] - s["uncertainty_us"]
            and s["unix_us"] + s["uncertainty_us"] < stop]
    result = {"min_files_per_pg": minimum}
    if not rows or any(s["issues"] or not all(k in s["metrics"] for k in keys) for s in rows):
        result["issue"] = "incomplete_audit_samples"
        return result
    passes, pgs, files, errors = (rows[-1]["metrics"][k] - rows[0]["metrics"][k] for k in keys)
    result.update(passes=passes, physical_pgs=pgs, files=files, incomplete_scans=errors)
    if errors:
        result["issue"] = "incomplete_audit_scan"
    elif passes < 2:
        result["issue"] = "unconfirmed_audit_pass"
    elif not pgs or files < minimum * pgs:
        result["issue"] = "insufficient_audit_files"
    return result
