# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Deterministic release trial schedules and offline evidence checks."""

from collections import Counter
from statistics import median
import json
import math

from _workload import percentiles
from _workload_distributed import (aggregate, check_clocks, combined, host_samples, partition,
                                   sample_digest, validate_plan, validate_report)


def read(path):
    return json.loads(path.read_text())


def trials(recipe):
    """Rotate the first profile between rounds. Keep the order identical across builds."""
    profiles = recipe["profiles"]
    rates = recipe["rates"]
    allowed = {"mixed", "read-heavy", "write-heavy", "churn", "metadata-heavy"}
    if not set(profiles) <= allowed:
        raise ValueError("unknown workload profile")
    for key in ("warmup_seconds", "step_seconds", "stress_seconds", "soak_seconds",
                "recovery_seconds", "drain_seconds"):
        if not 4 <= recipe[key] <= 9900:
            raise ValueError("each phase needs at least four seconds of samples")
    if not (0 <= recipe["max_missed_percent"] < 100 and recipe["min_samples"] > 0
            and recipe["max_root_growth_per_host"] >= 0 and recipe["p99_us"] > 0):
        raise ValueError("invalid measurement budgets")
    if (len(set(profiles)) != len(profiles) or not profiles or recipe["repeats"] < 2
            or rates != sorted(set(rates)) or not rates or rates[0] <= 0
            or recipe["stress_rate"] <= rates[-1]):
        raise ValueError("expected distinct profiles, repeats and increasing positive rates")
    rate = recipe.get("soak_only_rate", rates[0])
    if rate not in rates:
        raise ValueError("soak_only_rate must be one of the tested rates")
    repeats = 0 if "soak_only_rate" in recipe else recipe["repeats"]
    for i in range(repeats + 1):
        soak = i == repeats
        first = i % len(profiles)
        for profile in profiles[first:] + profiles[:first]:
            phases = []

            def phase(name, rate, duration):
                seconds = recipe[duration + "_seconds"]
                phases.append(dict(name=name, arrivals=rate * seconds,
                                   duration_ms=seconds * 1000, workload=dict(mix=profile)))

            phase("warmup", rates[0], "warmup")
            if soak:
                phase("soak", rate, "soak")
            else:
                for step in rates:
                    phase(f"rate-{step}", step, "step")
                phase("stress", recipe["stress_rate"], "stress")
                phase("recovery", rates[0], "recovery")
            phase("drain", 0, "drain")
            tag = "soak" if soak else f"step-{i+1}"
            yield f"{profile}-{tag}", dict(
                concurrency=recipe["concurrency"], verify_every=recipe["verify_every"],
                sample_ms=1000, max_seconds=sum(p["duration_ms"] for p in phases)//1000 + 35,
                phases=phases)


def phase_samples(samples, origin, end, skew):
    """Use complete samples inside a phase, including both ends of every delta."""
    rows = [s for s in samples if s["unix_us"] - skew >= origin
            and s["unix_us"] + s["duration_us"] + skew <= end]
    if len(rows) < 2 or rows[0]["unix_us"] - origin > 1_500_000 or end - rows[-1]["unix_us"] > 1_500_000:
        raise ValueError("missing phase boundary samples")
    return rows


def host_window(samples, pg_count, origin, end, skew):
    rows = phase_samples(samples, origin, end, skew)
    roots = [sum(row["roots"]) for row in rows]
    cpu = []
    io = []
    for row in rows:
        if len(row["roots"]) != pg_count or min(row["roots"]) < 0 or row["duration_us"] > 500_000:
            raise ValueError("incomplete replica scan")
    for a, b in zip(rows, rows[1:]):
        dt = b["mono_us"] - a["mono_us"]
        if not 0 < dt <= 1_500_000 or abs(b["unix_us"] - a["unix_us"] - dt) > 10_000:
            raise ValueError("sample gap or clock step")
        ticks = [y-x for x, y in zip(a["cpu"], b["cpu"], strict=True)]
        busy = b["disk"][9] - a["disk"][9]
        if sum(ticks) <= 0 or busy < 0 or any(b[k] < a[k] for k in ("rx_bytes", "tx_bytes")):
            raise ValueError("counter reset")
        cpu.append(100 * (1 - (ticks[3]+ticks[4])/sum(ticks)))
        io.append(busy * 100_000 / dt)
    width = min(5, len(rows)//2)
    return dict(samples=len(rows), first_roots=roots[0], peak_roots=max(roots), last_roots=roots[-1],
                growth=median(roots[-width:])-median(roots[:width]),
                final_pair_clear=roots[-2:] == [0, 0], peak_cpu_pct=max(cpu),
                peak_device_busy_pct=max(io), rx_bytes=rows[-1]["rx_bytes"]-rows[0]["rx_bytes"],
                tx_bytes=rows[-1]["tx_bytes"]-rows[0]["tx_bytes"])


def violations(recipe, stats):
    reasons = []
    if stats["failed"]:
        reasons.append("errors")
    if stats["missed"] * 100 > recipe["max_missed_percent"] * stats["scheduled"]:
        reasons.append("misses")
    if stats["action_us"]["samples"] < recipe["min_samples"]:
        reasons.append("sparse")
    elif stats["action_us"]["p99"] > recipe["p99_us"]:
        reasons.append("latency")
    if any(h["growth"] > recipe["max_root_growth_per_host"] for h in stats["hosts"]):
        reasons.append("reclaim_growth")
    return reasons


def check_operations(stats, rows, verify_every):
    lag = Counter()
    stats["verified_gets"] = 0
    for row in rows:
        operations = row["operations"]
        if (sum(op["completed"] for op in operations.values()) != row["completed"]
                or sum(sum(op["errors"].values()) for op in operations.values()) != row["failed"]):
            raise ValueError("request accounting mismatch")
        for operation in operations.values():
            if (sum(operation["latency_us"].values()) != operation["completed"]
                    or operation["succeeded"] + sum(operation["errors"].values()) != operation["completed"]):
                raise ValueError("incomplete operation histogram or outcome")
        if "GET" in operations:
            get = operations["GET"]
            if verify_every == 1 and get["verified"] != get["succeeded"]:
                raise ValueError("missing GET verification")
            stats["verified_gets"] += get["verified"]
        lag.update({int(k): v for k, v in row["dispatch_delay_us"].items()})
    stats["dispatch_delay_us"] = percentiles(lag)
    for reason in ("missed_busy", "missed_late", "missed_bandwidth", "missed_no_live_key"):
        stats[reason] = sum(row[reason] for row in rows)
    if (stats["action_us"]["samples"] != stats["completed"]
            or stats["dispatch_delay_us"]["samples"] != stats["dispatched"]):
        raise ValueError("missing latency observations")


def check_drain(stats, samples, start, end, settled, skew):
    # A completion bin can straddle the beginning of the idle phase.
    # Require both terminal scans to start after the last completion.
    clear = all(h["final_pair_clear"] for h in stats["hosts"])
    for metrics, host in zip(stats["hosts"], samples, strict=True):
        after = [s for s in host if s["unix_us"] - skew >= max(start, settled)
                 and s["unix_us"] + s["duration_us"] + skew <= end]
        last_debt = max((j for j, row in enumerate(after) if any(row["roots"])), default=-1)
        if last_debt + 2 < len(after):
            confirm = after[last_debt + 2]
            metrics["clear_by_us"] = confirm["unix_us"] + confirm["duration_us"] + skew - start
        else:
            clear = False
    stats["violations"] = [] if clear else ["undrained"]


def soak_windows(stats, reports, begin, duration):
    # The timeline charges completions to response time and misses to due time.
    # Retain these windows for drift checks alongside exact phase accounting.
    stats["windows"] = []
    for first in range(begin, begin + duration, 30):
        stop = min(first+30, begin + duration)
        bins = [b for report in reports.values() for b in report["timeline"]["bins"][first:stop]]
        window = combined(bins)
        stats["windows"].append(dict(offset_s=first-begin, duration_s=stop-first,
                                     action_us=window["action_us"], failed=window["failed"],
                                     missed=sum(b["missed"] for b in bins)))


def load_observations(path, summary, schedule):
    n = len(summary["hosts"])
    start = summary["start_unix_us"]
    if n != len(summary["endpoints"]) or len({h["machine"] for h in summary["hosts"]}) != n:
        raise ValueError("incomplete or duplicate host identity")
    if any(len(summary[k]) != n for k in ("before", "after", "roles_before", "roles_after")):
        raise ValueError("incomplete host coverage")
    samples = []
    for i in range(n):
        for role in ("frontend", "control", "storage"):
            if summary["roles_before"][i][role]["identity"] != summary["roles_after"][i][role]["identity"]:
                raise ValueError("restarted service")
        evidence = read(path / f"host-{i}.json")
        rows = host_samples(evidence, summary, i)
        if summary.get("sample_sha256", {}).get(evidence["machine"]) != sample_digest(rows):
            raise ValueError(f"sample digest mismatch for host {i}")
        host_window(rows, summary["storage"]["pg_count"], start,
                    start + sum(p["duration_ms"] for p in schedule["phases"]) * 1000,
                    summary["tolerance_us"])
        samples.append(rows)
    return samples


def generator_cpu_seconds(value):
    if type(value) not in (int, float) or value < 0 or (type(value) is float and not math.isfinite(value)):
        raise ValueError("invalid generator CPU time")
    return value


def trial_result(path, recipe, schedule):
    summary = read(path / "summary.json")
    if summary["schedule"] != schedule or summary["issues"] not in ([], ["missed or failed foreground actions"]):
        raise ValueError(f"{path}: invalid schedule or collection issues")
    plan = summary["plan"]
    validate_plan(plan, summary["cluster_id"], summary["endpoints"])
    start = summary["start_unix_us"]
    samples = load_observations(path, summary, schedule)
    spread = check_clocks(summary["before"] + summary["after"], summary["tolerance_us"])
    if len(summary["client_exits"]) != len(plan["members"]):
        raise ValueError("missing client exit")
    reports = {}
    client_cpu = []
    for i, member in enumerate(plan["members"]):
        raw = read(path / f"client-{i}.json")
        report = raw["report"]
        client_cpu.append(generator_cpu_seconds(raw.get("client_cpu_s")))
        if raw["status"] != summary["client_exits"][i] or raw["status"] not in (0, 1):
            raise ValueError("unexpected generator exit")
        validate_report(report, member, partition(schedule, plan, i, start), summary["tolerance_us"])
        incomplete = any(p["failed"] or p["scheduled"] != p["completed"] for p in report["phases"])
        if raw["status"] != int(incomplete):
            raise ValueError("client exit disagrees with phase results")
        reports[i] = report
    result = aggregate(reports, schedule, len(plan["members"]))
    if any(summary[key] != value for key, value in result.items()):
        raise ValueError("report and summary disagree")
    phases = {}
    for i, (spec, stats) in enumerate(zip(schedule["phases"], result["phases"], strict=True)):
        end = start + spec["duration_ms"] * 1000
        stats["hosts"] = [host_window(rows, summary["storage"]["pg_count"], start, end,
                                      summary["tolerance_us"]) for rows in samples]
        rows = [r["phases"][i] for r in reports.values()]
        check_operations(stats, rows, recipe["verify_every"])
        if spec["name"] == "drain":
            last = max((b["offset_ms"] + schedule["sample_ms"] for b in result["bins"] if b["completed"]),
                       default=0)
            settled = summary["start_unix_us"] + last * 1000
            check_drain(stats, samples, start, end, settled, summary["tolerance_us"])
        else:
            stats["violations"] = violations(recipe, stats)
        if spec["name"] == "soak":
            begin = (start - summary["start_unix_us"]) // 1_000_000
            soak_windows(stats, reports, begin, spec["duration_ms"] // 1000)
        phases[spec["name"]] = stats
        start = end
    return dict(phases=phases, clock_spread_us=spread, start_unix_us=summary["start_unix_us"],
                client_cpu_s=client_cpu,
                retired_workers=sum(r["retired_workers"] for r in reports.values()))


def remaining(directory, recipe, plan):
    """A resume must not replace evidence or fill gaps between completed trials."""
    pending = []
    for name, schedule in trials(recipe):
        path = directory / name
        config = directory / (name + ".json")
        if not path.exists() and not config.exists():
            pending.append((name, schedule))
            continue
        if pending or not (path / "summary.json").exists() or not config.exists():
            raise ValueError("incomplete or out-of-order trial")
        if read(config) != schedule or read(path / "summary.json")["plan"] != plan:
            raise ValueError("different schedule or plan")
        trial_result(path, recipe, schedule)
    return pending


def series(directory):
    experiment = read(directory / "experiment.json")
    recipe = experiment["recipe"]
    results = {}
    identity = None
    previous_end = 0
    processes = None
    for name, schedule in trials(recipe):
        path = directory / name
        summary = read(path / "summary.json")
        current = {k: summary[k] for k in ("hosts", "endpoints", "storage", "client_sha256",
                                          "server_sha256", "cluster_sha256", "plan", "tolerance_us")}
        if identity is not None and current != identity:
            raise ValueError(f"{name} changed topology, binaries or dataset")
        identity = current
        actors = [{role: data["identity"] for role, data in node.items()}
                  for node in summary["roles_before"]]
        if processes is not None and actors != processes:
            raise ValueError("service restarted between trials")
        processes = actors
        if summary["start_unix_us"] < previous_end:
            raise ValueError(f"{name} out of order or overlapping")
        previous_end = summary["start_unix_us"] + sum(p["duration_ms"] for p in schedule["phases"]) * 1000
        results[name] = trial_result(path, recipe, schedule)
    traces = directory / "traces.json"
    if traces.exists():
        attach_traces(read(traces), results, recipe, identity)
    errors = Counter()
    verified = 0
    for result in results.values():
        for phase in result["phases"].values():
            errors.update(phase["errors"])
            verified += phase["verified_gets"]
    return dict(experiment, identity=identity, trials=results, traced=traces.exists(),
                errors=dict(errors), verified_gets=verified)


def attach_traces(trace, results, recipe, identity):
    expected = []
    margin = identity["tolerance_us"]
    for name, schedule in trials(recipe):
        start = results[name]["start_unix_us"]
        for spec in schedule["phases"]:
            end = start + spec["duration_ms"] * 1000
            if spec["arrivals"]:
                expected.append(dict(trial=name, phase=spec["name"], begin=start+margin, end=end-margin))
            start = end
    if expected != trace["windows"] or len(trace["hosts"]) != len(identity["hosts"]):
        raise ValueError("unmatched trace windows")
    for i, host in enumerate(trace["hosts"]):
        for role in ("frontend", "storage"):
            for window, counts in zip(expected, host[role], strict=True):
                phase = results[window["trial"]]["phases"][window["phase"]]
                phase["hosts"][i][role] = counts


def phase_range(rows):
    """Keep inter-trial spread separate from within-trial histograms."""
    def bounds(values):
        values = list(values)
        return [min(values), max(values)] if values else None

    return dict(trials=len(rows), passing=sum(not row["violations"] for row in rows),
                p99_us=bounds(row["action_us"]["p99"] for row in rows if row["completed"]),
                missed=bounds(row["missed"] for row in rows), failed=bounds(row["failed"] for row in rows),
                violations=sorted(set().union(*(row["violations"] for row in rows))))


def profile_result(recipe, results, profile):
    soak = results[f"{profile}-soak"]["phases"]
    clean = not any(p["violations"] for p in soak.values())
    if "soak_only_rate" in recipe:
        return dict(steps={}, passing_steps=[], soak_rate=recipe["soak_only_rate"],
                    soak_confirmed=clean, recovered_and_drained=None)
    steps = [results[f"{profile}-step-{i+1}"]["phases"] for i in range(recipe["repeats"])]
    spread = {key: phase_range([trial[key] for trial in steps]) for key in steps[0]}
    # A higher isolated pass cannot bridge an unmeasured or failing step.
    passed = []
    for rate in recipe["rates"]:
        if spread[f"rate-{rate}"]["violations"]:
            break
        passed.append(rate)
    low = recipe["rates"][0]
    return dict(steps=spread, passing_steps=passed, soak_rate=low,
                soak_confirmed=bool(passed) and clean,
                recovered_and_drained=not (spread["recovery"]["violations"] or spread["drain"]["violations"]))


def compare(baseline, candidate):
    recipe = baseline["recipe"]
    if recipe != candidate["recipe"]:
        raise ValueError("different experimental protocols")
    a, b = baseline["identity"], candidate["identity"]
    for key in ("hosts", "endpoints", "storage", "client_sha256", "tolerance_us"):
        if a[key] != b[key]:
            raise ValueError(f"unmatched {key}")
    if a["plan"]["members"] != b["plan"]["members"] or a["plan"]["dataset"] != b["plan"]["dataset"]:
        raise ValueError("unmatched dataset or key ranges")
    if a["plan"]["cluster_id"] == b["plan"]["cluster_id"]:
        raise ValueError("expected independent deployments")
    changes = []
    for profile in recipe["profiles"]:
        old, new = [profile_result(recipe, s["trials"], profile) for s in (baseline, candidate)]
        changes.append(dict(profile=profile, baseline=old, candidate=new,
                            lost_steps=sorted(set(old["passing_steps"])-set(new["passing_steps"])),
                            gained_steps=sorted(set(new["passing_steps"])-set(old["passing_steps"]))))
    return dict(baseline=baseline, candidate=candidate, comparisons=changes)
