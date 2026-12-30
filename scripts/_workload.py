# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Debug metrics collection and single-host workload analysis."""

from collections import Counter
import http.client
import re

import _workload_rpc as rpc

DEPTH = "object_payload_reclaim_outstanding_depth"
HTTP_METHODS = ("get", "head", "put", "delete", "post", "options", "other")
HTTP_EVENTS = ("admitted", "finished", "timed_out", "closed", "cancelled")
WORK_CLASSES = ("known_damage_repair", "backfill_candidate_scan", "routine_backfill",
                "reclaim_cleanup", "lifecycle_cleanup", "opportunistic_scan", "routine_metadata_checkpoint")
WORK_EVENTS = ("admitted", "finished", "denied_limit", "denied_foreground_pressure",
               "denied_known_damage_active", "denied_backlog_pressure")
ADMISSION_GAUGES = {
    "http_admission_limit", "http_admission_budget_us",
    *(f"http_{m}_{g}" for m in HTTP_METHODS for g in ("waiting", "active")),
    *(f"background_{c}_{g}" for c in WORK_CLASSES for g in ("active", "limit")),
}
RECOVERY_SAMPLE = tuple(f"metadata_command_recovery_sample_{name}" for name in (
    "cluster_epoch", "pg_id", "log_index", "in_progress",
    "awaiting_authorized_recovery", "handoff_requested",
))
GAUGES = ADMISSION_GAUGES | {
    *RECOVERY_SAMPLE,
    "metadata_command_recovery_flights_max",
    "reclaim_worker_active", "reclaim_worker_completion_age_us",
    "reclaim_scan_in_pass", "reclaim_scan_next_pg",
    "reclaim_scan_progress_age_us", "reclaim_scan_due_in_us",
    rpc.POOL_COUNT, DEPTH, "object_payload_reclaim_queue_depth", "reclaim_work_queue_depth",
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
    "reclaim_scan_capacity_rescheduled_total",
    rpc.REGISTRATIONS,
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
ADMISSION = re.compile(
    r'(http_admission|background_work_admission_by_class)(_elapsed_us)?_total'
    r'\{(?:method|class)="([A-Za-z_]+)",event="([a-z_]+)"\}')
HTTP_GAUGE = re.compile(r'http_admission_(waiting|active)\{method="([A-Z]+)"\}')
WORK_GAUGE = re.compile(r'background_work_(active|limit)\{class="([a-z_]+)"\}')


def scrape(endpoint, context):
    if endpoint.scheme == "https":
        conn = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, timeout=1, context=context)
    else:
        conn = http.client.HTTPConnection(endpoint.hostname, endpoint.port, timeout=1)
    try:
        conn.request("GET", "/__argmin/debug/metrics")
        response = conn.getresponse()
        if response.status != 200:
            raise ValueError(f"HTTP {response.status}")
        body = response.read(8_388_609)
        if len(body) > 8_388_608:
            raise ValueError("metrics too large")
        return parse_metrics(body.decode())
    finally:
        conn.close()


def parse_metrics(body):
    """Keep gauge names and collapse PG dimensions. Absent series stay absent."""
    metrics = {}
    for line in body.splitlines():
        fields = line.split()
        if len(fields) != 2:
            continue
        name, value = fields
        if name in GAUGES or name in COUNTERS or rpc.METRIC.fullmatch(name):
            metrics[name] = int(value)
        elif match := EVENT.fullmatch(name):
            key = "reclaim_" + match[1]
            metrics[key] = metrics.get(key, 0) + int(value)
        elif match := SCAN_EVENT.fullmatch(name):
            key = "reclaim_discovery_" + match[1]
            metrics[key] = metrics.get(key, 0) + int(value)
        elif match := ADMISSION.fullmatch(name):
            prefix = "http" if match[1] == "http_admission" else "background"
            metrics[f"{prefix}_{match[3].lower()}_{match[4]}{match[2] or ''}"] = int(value)
        elif match := HTTP_GAUGE.fullmatch(name):
            metrics[f"http_{match[2].lower()}_{match[1]}"] = int(value)
        elif match := WORK_GAUGE.fullmatch(name):
            metrics[f"background_{match[2]}_{match[1]}"] = int(value)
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


def annotate(samples, interval_us, *, private=False):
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
        elif not private and DEPTH not in current:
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
            keys = {k for k in (old.keys() & current.keys()) - GAUGES if not rpc.gauge(k)}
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


def admission_summary(samples, elapsed_us):
    """Use complete adjacent observations wholly inside the foreground window."""
    window = [i for i, s in enumerate(samples) if 0 <= s["offset_us"] - s["uncertainty_us"]
              and s["offset_us"] + s["uncertainty_us"] < elapsed_us]
    if len(window) < 2 or window[-1] - window[0] + 1 != len(window):
        return {"issue": "incomplete_admission_window"}
    rows = samples[window[0]:window[-1] + 1]
    if any(s["issues"] for s in rows):
        return {"issue": "incomplete_admission_window"}
    result = {"first_offset_us": rows[0]["offset_us"], "last_offset_us": rows[-1]["offset_us"]}
    for group, classes, events in (("http", HTTP_METHODS, HTTP_EVENTS),
                                   ("background", WORK_CLASSES, WORK_EVENTS)):
        classes_result = {}
        result[group] = classes_result
        for name in classes:
            prefix = f"{group}_{name}_"
            gauges = ["active", "waiting"] if group == "http" else ["active"]
            limits = (["http_admission_limit", "http_admission_budget_us"] if group == "http"
                      else [prefix + "limit"])
            counters = [event + suffix for event in events for suffix in ("", "_elapsed_us")]
            required = set(limits) | {prefix + k for k in gauges + counters}
            keys = {prefix + k for k in counters}
            if (any(not required <= s["metrics"].keys() for s in rows)
                    or any(not keys <= s["delta"].keys() for s in rows[1:])):
                classes_result[name] = {"issue": "missing_admission_metrics"}
                continue
            if any(len({s["metrics"][k] for s in rows}) != 1 for k in limits):
                classes_result[name] = {"issue": "admission_limit_changed"}
                continue
            summary = {"limit": rows[0]["metrics"][limits[0]]}
            if group == "http":
                summary["budget_us"] = rows[0]["metrics"]["http_admission_budget_us"]
            for k in gauges:
                summary["peak_" + k] = max(s["metrics"][prefix + k] for s in rows)
            for k in counters:
                summary[k] = sum(s["delta"][prefix + k] for s in rows[1:])
            classes_result[name] = summary
    return result


def join(report, samples, interference=None, *, private=False):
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
    annotate(samples, interval // 2, private=private)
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
    if final is None and not private:
        problems["missing_final_depth"] += 1
    if interference:
        if not any(row["interference_bins"] for row in rows):
            problems["missing_interference_overlap"] += 1
        other_drift = other["end_unix_us"] - other["start_unix_us"] - interference["elapsed_us"]
        if abs(other_drift) > 5000:
            problems["interference_clock_unreliable"] += 1
    admission = ({"issue": "incomplete_admission_window"}
                 if problems["clock_unreliable"] or problems["missing_interval"]
                 else admission_summary(samples, report["elapsed_us"]))
    # Old captures do not have this instrumentation. Once observed, require
    # complete admission evidence, including the zero-valued event series.
    if private:
        admission = {"issue": "admission_events_unavailable"}
    elif any(not ADMISSION_GAUGES.isdisjoint(s["metrics"]) for s in samples):
        if "issue" in admission:
            problems[admission["issue"]] += 1
        else:
            for group in ("http", "background"):
                problems.update(row["issue"] for row in admission[group].values() if "issue" in row)
    storage_rpc = {"unavailable": "private_metrics_schema"} if private else rpc.summarize(samples, admission)
    if "issue" in storage_rpc:
        problems[storage_rpc["issue"]] += 1
    return {
        "storage_rpc": storage_rpc,
        "clock_drift_us": drift, "issues": dict(problems), "bins": rows,
        "samples": samples, "percentiles_us": merge(timeline["bins"]),
        "admission": admission,
        "peak_outstanding": max(depths, default=None),
        "final_outstanding": final,
        "observed_completion_delta": observed_delta("reclaim_completed"),
        "observed_reclaim_error_delta": observed_delta("reclaim_error"),
        "observed_pg_capacity_deferred_delta": observed_delta("reclaim_pg_capacity_deferred"),
    }


def admission_lines(admission):
    if "issue" in admission:
        return [f"admission {admission['issue']}"]
    lines = ["admission class limit peak_active peak_waiting event count elapsed_us"]
    for group, events in (("http", HTTP_EVENTS), ("background", WORK_EVENTS)):
        for name, row in admission[group].items():
            if "issue" in row:
                lines.append(f"{group} {name} {row['issue']}")
                continue
            for event in events:
                if row[event]:
                    lines.append(f"{group} {name} {row['limit']} {row['peak_active']} "
                                 f"{row.get('peak_waiting', 'NA')} {event} {row[event]} "
                                 f"{row[event + '_elapsed_us']}")
    return lines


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
