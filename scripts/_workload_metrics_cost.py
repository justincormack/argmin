# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Compare idle and foreground costs across matched private metrics and audit trials."""

import argparse
from collections import Counter
import json
from pathlib import Path

from _workload import percentiles
from _workload_cost import FIXTURES, deployment_identity, matched_configuration, measure
from _workload_metrics import MAX_READ_NS, valid_gauges, valid_source
from _workload_recovery import inside
from _workload_regression import phase_samples, read


# Listener enablement is a startup setting. Repeat the disabled arm on a
# fresh deployment after the two reversed enabled pairs.
DEPLOYMENTS = {
    "off1": ("disabled-1",),
    "enabled": ("enabled-1", "scrape-1", "scrape-2", "enabled-2"),
    "off2": ("disabled-2",),
    "audit": ("bound-1", "fixed-1", "recovery-1", "recovery-2", "fixed-2", "bound-2"),
}
MODES = {"disabled": "plain", "enabled": "plain", "scrape": "plain",
         "bound": "instrumented", "fixed": "audit", "recovery": "recovery"}
ROLES = ("control", "storage", "frontend")


def validate_samples(samples, mode, source, roles, initial, final):
    """Check every observation, including the ones straddling phase boundaries."""
    previous = None
    counters = initial
    if len(samples) < 2 or set(roles) != set(ROLES):
        raise ValueError("incomplete host or role samples")
    expected = {"mode", "roles", "cpu_us"}
    if mode != "disabled":
        expected.add("source")
    if mode == "scrape":
        expected.update(("gauges", "scrape"))
    for row in samples:
        item = row["metrics_cost"]
        if (set(item) != expected or item["mode"] != mode or item["roles"] != roles
                or item.get("source") != source):
            raise ValueError("changed private metrics mode, listener or process")
        if any(type(value) is not int or value < 0 for value in row["roots"]):
            raise ValueError("invalid reclaim count")
        current = item["cpu_us"]
        if (set(current) != set(ROLES) or any(type(current[k]) is not int
                or not 0 <= counters[k] <= current[k] <= final[k] for k in ROLES)):
            raise ValueError("missing or reset role CPU counter")
        counters = current
        begin = row["mono_us"]
        if (type(begin) is not int or type(row["duration_us"]) is not int
                or not 0 < row["duration_us"] <= 500_000
                or previous is not None and not 950_000 <= begin - previous <= 1_500_000):
            raise ValueError("unexpected host sampling cadence")
        previous = begin
        if mode != "scrape":
            continue
        timing = item["scrape"]
        if (not inside(timing, begin * 1000, (begin + row["duration_us"] + 1) * 1000)
                or timing["after_ns"] - timing["before_ns"] > MAX_READ_NS
                or timing["source"] != source):
            raise ValueError("invalid private scrape timing or source")
        if timing["status"] == "ok":
            if not valid_gauges(item["gauges"]):
                raise ValueError("incomplete private scrape")
        elif timing["status"] not in ("timeout", "unavailable") or item["gauges"] != {}:
            raise ValueError("invalid private scrape failure")


def scrape_counts(readings):
    failures = Counter(r["status"] for r in readings if r["status"] != "ok")
    latencies = Counter((r["after_ns"] - r["before_ns"] + 999) // 1000 for r in readings)
    return dict(attempts=len(readings), errors=dict(failures), latency_us=percentiles(latencies))


def phase_metrics(rows):
    elapsed = rows[-1]["mono_us"] - rows[0]["mono_us"]
    first, last = (row["metrics_cost"]["cpu_us"] for row in (rows[0], rows[-1]))
    cpu = {role: (last[role] - first[role]) * 1000 / elapsed for role in ROLES}
    readings = [row["metrics_cost"]["scrape"] for row in rows if "scrape" in row["metrics_cost"]]
    hz = 0
    if readings:
        hz = (len(readings) - 1) * 1e9 / (readings[-1]["before_ns"] - readings[0]["before_ns"])
    return cpu, dict(scrape_counts(readings), hz=hz)


def source_for(summary, i, mode, roles):
    config = summary["metrics_cost"]
    source = config["sources"][i]
    if mode == "disabled":
        if source is not None:
            raise ValueError("unexpected listener")
        return None
    if (not valid_source(source) or source["host"] != summary["hosts"][i]["host"]
            or source["server"] != roles["frontend"]
            or source["path"] != f"{config['socket_root']}/fe-{i+1}.sock"):
        raise ValueError("wrong listener identity")
    audit = summary.get("publication_audit", {})
    if audit.get("version") == 4:
        recovery = audit["openings"][i]["recovery"]["source"]
        if dict(source, capture=recovery["capture"]) != recovery:
            raise ValueError("recovery and periodic listener mismatch")
    return source


def completion_rates(schedule, bins):
    """Count successes by completion time, including work carried across phases."""
    interval = schedule["sample_ms"]
    begin = 0
    for spec in schedule["phases"]:
        duration = spec["duration_ms"]
        if duration % interval:
            raise ValueError("phase boundary splits a completion bin")
        end = begin + duration // interval
        if end > len(bins):
            raise ValueError("missing completion bins")
        successes = 0
        for i in range(begin, end):
            row = bins[i]
            completed, failed = row["completed"], row["failed"]
            if (row["offset_ms"] != i * interval or type(completed) is not int
                    or type(failed) is not int or not 0 <= failed <= completed):
                raise ValueError("invalid completion bin")
            successes += completed - failed
        yield spec["name"], successes * 1000 / duration
        begin = end


def trial(path, summary, arm):
    mode = arm if arm in ("disabled", "enabled") else "scrape"
    config = summary["metrics_cost"]
    if config["mode"] != mode or config["interval_ms"] != 1000 or len(config["sources"]) != 3:
        raise ValueError("wrong observation settings")
    result = measure(path, summary, MODES[arm], fixture="metrics-cost.json")
    result["max_inflight_requests"] = summary["max_inflight_requests"]
    skew = summary["tolerance_us"]
    result["periodic_scrapes"] = []
    periodic = []
    for i in range(3):
        before, after = (summary[key][i] for key in ("roles_before", "roles_after"))
        roles = {k: before[k]["identity"] for k in ROLES}
        source = source_for(summary, i, mode, roles)
        samples = read(path / f"host-{i}.json")["samples"]
        initial = {k: int(before[k]["cpu_stat"]["usage_usec"]) for k in ROLES}
        final = {k: int(after[k]["cpu_stat"]["usage_usec"]) for k in ROLES}
        validate_samples(samples, mode, source, roles, initial, final)
        start = result["start_unix_us"]
        end = start + sum(p["duration_ms"] for p in summary["schedule"]["phases"]) * 1000
        full = phase_samples(samples, start, end, skew)
        result["periodic_scrapes"].append(phase_metrics(full)[1])
        if mode == "scrape":
            periodic.extend(row["metrics_cost"]["scrape"] for row in full)
        for spec in summary["schedule"]["phases"]:
            end = start + spec["duration_ms"] * 1000
            rows = phase_samples(samples, start, end, skew)
            if spec["name"] == "idle" and any(any(row["roots"]) for row in rows):
                raise ValueError("nonzero initial reclaim debt")
            cpu, scrapes = phase_metrics(rows)
            stats = result["phases"][spec["name"]]
            stats["hosts"][i]["cpu_ms_per_s"].update(cpu)
            stats["hosts"][i]["scrapes"] = scrapes
            for role, value in cpu.items():
                stats["cpu_ms_per_s"][role] = stats["cpu_ms_per_s"].get(role, 0) + value
            start = end
    result["combined_scrapes"] = scrape_counts(periodic)
    for name, rate in completion_rates(summary["schedule"], summary["bins"]):
        stats = result["phases"][name]
        if name == "idle":
            # The idle control deliberately has no latency histogram.
            stats.pop("violations")
        stats["success_per_s"] = rate
        stats["slow_down"] = stats["errors"].get("SlowDown", 0)
        stats["other_errors"] = stats["failed"] - stats["slow_down"]
    if arm == "recovery":
        # Keep socket wait/confirmation traffic out of the scheduled scrape statistics.
        for i, recovery in enumerate(result["recovery"]):
            counts, latency = Counter(), Counter()
            with (path / f"recovery-{i}.jsonl").open() as stream:
                for line in stream:
                    scrape = json.loads(line)["sample"]["scrape"]
                    if scrape is None:
                        counts["no_scrape"] += 1
                    else:
                        counts[scrape["status"]] += 1
                        latency[(scrape["after_ns"] - scrape["before_ns"] + 999)//1000] += 1
            recovery["wait_scrapes"] = dict(status=dict(counts), latency_us=percentiles(latency))
    return result


def compare(root):
    results = {}
    common = None
    servers = {}
    clusters = set()
    decoders = set()
    runs = set()
    captures = set()
    previous_end = 0
    for group, trials in DEPLOYMENTS.items():
        deployment = None
        for name in trials:
            path = root / f"{group}-cluster" / name
            arm = name.split("-")[0]
            s = read(path / "summary.json")
            if s["storage"]["pg_count"] != 16:
                raise ValueError("expected 16 PGs")
            matched = matched_configuration(s, read(FIXTURES / "multihost-dataset.json"))
            if common is not None and common != matched:
                raise ValueError(f"{name} changed hosts, keys, client or configuration")
            common = matched
            build = "audit" if group == "audit" else "plain"
            if servers.setdefault(build, s["server_sha256"]) != s["server_sha256"]:
                raise ValueError("changed release binary")
            if "publication_audit" in s:
                decoders.add(s["publication_audit"]["decoder_sha256"])
            if MODES[arm] != "plain":
                run = s["schedule"]["mutation_run"]
                if run in runs:
                    raise ValueError("reused mutation run")
                runs.add(run)
            sources = []
            for source in s["metrics_cost"]["sources"]:
                if source is not None:
                    if source["capture"] in captures:
                        raise ValueError("reused metrics capture")
                    captures.add(source["capture"])
                    sources.append(dict(source, capture=None))
            current = (deployment_identity(s), sources)
            if deployment is None:
                if s["cluster_id"] in clusters:
                    raise ValueError("expected fresh deployment")
                clusters.add(s["cluster_id"])
            elif deployment != current:
                raise ValueError(f"{name} changed deployment")
            deployment = current
            if s["start_unix_us"] < previous_end:
                raise ValueError("overlapping or reordered trials")
            results[name] = trial(path, s, arm)
            previous_end = s["start_unix_us"] + sum(p["duration_ms"] for p in s["schedule"]["phases"]) * 1000
    if len(set(servers.values())) != 2 or len(decoders) != 1:
        raise ValueError("expected distinct ordinary and audit binaries and a single decoder")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(json.dumps(compare(parser.parse_args().directory), indent=2))
