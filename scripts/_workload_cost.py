# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Replay the two matched release deployments described in guides/s3-workload.md."""

import argparse
import json
from pathlib import Path
import re

from _workload_distributed import sample_digest
from _workload_regression import phase_samples, read, trial_result
from _workload_replicas import replay


FIXTURES = Path(__file__).parent / "fixtures/workload"


def check_cpu_counters(rows, auditing):
    fields = ("observer_cpu_ns", "decoder_ticks") if auditing else ("observer_cpu_ns",)
    if not auditing and any(row["decoder_ticks"] is not None for row in rows):
        raise ValueError("unexpected decoder on a control")
    for field in fields:
        previous = 0
        for row in rows:
            value = row.get(field)
            if type(value) is not int or value < previous:
                raise ValueError(f"missing or reset {field}")
            previous = value


def phase_cpu_rates(samples, phases, start, skew, hz, auditing):
    """Check continuity across phase boundaries, then report CPU ms/s per phase."""
    if type(hz) is not int or hz <= 0:
        raise ValueError("invalid clock frequency")
    stop = start + sum(p["duration_ms"] for p in phases) * 1000
    check_cpu_counters(phase_samples(samples, start, stop, skew), auditing)
    for spec in phases:
        end = start + spec["duration_ms"] * 1000
        rows = phase_samples(samples, start, end, skew)
        first, last = rows[0], rows[-1]
        elapsed_us = last["mono_us"] - first["mono_us"]
        observer = last["observer_cpu_ns"] - first["observer_cpu_ns"]
        ticks = last["decoder_ticks"] - first["decoder_ticks"] if auditing else 0
        yield spec["name"], dict(observer=observer / elapsed_us,
                                 decoder=ticks * 1e9 / hz / elapsed_us if auditing else 0)
        start = end


def measure(path, summary, mode, *, fixture="audit-cost.json"):
    schedule = read(FIXTURES / fixture)
    auditing = mode in ("audit", "recovery")
    if mode != "plain":
        run = summary["schedule"]["mutation_run"]
        if not re.fullmatch("[0-9a-f]{32}", run):
            raise ValueError("invalid mutation ID")
        schedule.update(mutation_run=run, max_payload_bytes_per_second=None)
    launch = read(path / "launch.json")
    required = {"operation", "hosts", "roles_before", "endpoints", "plan", "storage", "schedule",
                "start_unix_us", "tolerance_us", "before", "cluster_id", "cluster_sha256",
                "client_sha256", "server_sha256"}
    if "metrics_cost" in summary:
        required.update(("metrics_cost", "max_inflight_requests"))
    if (not required <= launch.keys() or launch["issues"] or launch["operation"] != "run"
            or any(summary[key] != value for key, value in launch.items() if key != "issues")
            or ("publication_audit" in summary) != auditing):
        raise ValueError("launch and summary disagree")
    result = trial_result(path, read(FIXTURES / "regression.json"), schedule)
    if auditing:
        config = launch["publication_audit"]
        evidence = replay(path)
        recovering = mode == "recovery"
        if (config["version"] != (4 if recovering else 1) or config["tail_seconds"] != 2
                or (recovering and config["recovery_timeout"] != 30) or evidence["issues"]
                or evidence != summary["publications"]):
            raise ValueError("invalid publication evidence")
        if recovering:
            result["recovery"] = evidence["recovery"]
        result.update(commands=evidence["commands"], copies=evidence["copies"],
                      replica_bytes=sum((path / f"replica-{i}.json").stat().st_size for i in range(3)))
    elif "publication_audit" in launch or "publications" in summary:
        raise ValueError("unexpected publication reader")
    for i, host in enumerate(summary["hosts"]):
        samples = read(path / f"host-{i}.json")["samples"]
        if sample_digest(samples) != summary["sample_sha256"][host["machine"]]:
            raise ValueError("host samples changed during replay")
        rates = phase_cpu_rates(samples, schedule["phases"], result["start_unix_us"],
                                summary["tolerance_us"], host["ticks_per_second"], auditing)
        for name, cpu in rates:
            result["phases"][name]["hosts"][i]["cpu_ms_per_s"] = cpu
    for stats in result["phases"].values():
        stats["cpu_ms_per_s"] = {
            key: sum(host["cpu_ms_per_s"][key] for host in stats["hosts"])
            for key in ("observer", "decoder")
        }
    return result


def matched_configuration(summary, dataset):
    plan = summary["plan"]
    if len(summary["hosts"]) != 3 or len(plan["members"]) != 3 or plan["dataset"] != dataset:
        raise ValueError("expected three generators on the multihost dataset")
    # The original audit-only archives predate admission evidence. Never
    # treat an absent setting as an observed server default.
    limit = summary.get("max_inflight_requests")
    if "metrics_cost" in summary or "max_inflight_requests" in summary:
        if limit != "default" and not (type(limit) is int and 1 <= limit < 2**32):
            raise ValueError("missing or invalid S3 admission limit")
    return (summary["hosts"], summary["endpoints"], summary["storage"], limit,
            summary["client_sha256"], summary["tolerance_us"], plan["members"])


def deployment_identity(summary):
    roles = [{k: v["identity"] for k, v in node.items()} for node in summary["roles_before"]]
    return summary["cluster_sha256"], summary["server_sha256"], summary["cluster_id"], roles


def compare(root):
    results = {}
    common = None
    previous_end = 0
    runs = set()
    servers = set()
    clusters = set()
    decoders = set()
    for directory, a, b in (("plain-cluster", "plain", "tagged"),
                            ("audit-cluster", "instrumented", "audit")):
        deployment = None
        for mode, repeat in ((a, 1), (b, 1), (b, 2), (a, 2)):
            name = f"{mode}-{repeat}"
            path = root / directory / name
            s = read(path / "summary.json")
            matched = matched_configuration(s, read(FIXTURES / "multihost-dataset.json"))
            if common is not None and common != matched:
                raise ValueError(f"{name} changed hosts, keys, client or configuration")
            common = matched
            current = deployment_identity(s)
            if deployment is not None and deployment != current:
                raise ValueError(f"{name} changed deployment")
            deployment = current
            servers.add(s["server_sha256"])
            clusters.add(s["cluster_id"])
            if mode == "audit":
                decoders.add(s["publication_audit"]["decoder_sha256"])
            if mode != "plain":
                run = s["schedule"]["mutation_run"]
                if run in runs:
                    raise ValueError("reused mutation run")
                runs.add(run)
            if s["start_unix_us"] < previous_end:
                raise ValueError("overlapping or reordered trials")
            results[name] = measure(path, s, mode)
            previous_end = s["start_unix_us"] + sum(p["duration_ms"] for p in s["schedule"]["phases"]) * 1000
    if len(clusters) != 2 or len(servers) != 2 or len(decoders) != 1:
        raise ValueError("expected two deployments, two server binaries and one decoder")
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    print(json.dumps(compare(parser.parse_args().directory), indent=2))
