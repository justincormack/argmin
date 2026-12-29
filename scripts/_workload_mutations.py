# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Client mutation evidence for scheduled workloads. Publication requires a separate audit."""

from bisect import bisect_right
from collections import Counter
from itertools import accumulate
import json
import os
import re
import secrets


def recording_schedule(schedule):
    if "mutation_run" in schedule:
        raise ValueError("mutation_run is assigned by the launcher")
    return dict(schedule, mutation_run=secrets.token_hex(16),
                max_payload_bytes_per_second=schedule.get("max_payload_bytes_per_second"))


def save_launch(directory, launch):
    with (directory / "launch.json").open("x") as out:
        json.dump(launch, out)
        out.flush()
        os.fsync(out.fileno())


def check_request_ids(reports):
    seen = set()
    for report in reports:
        for attempt in report["mutations"]:
            request = attempt["request_id"]
            if request in seen:
                raise ValueError("duplicate mutation request ID across clients")
            seen.add(request)


# Match Profile::choose and the first Stream::word for each global arrival.
MIX_CUTOFFS = {
    "mixed": (50, 65, 85, 90),
    "read-heavy": (80, 90, 95, 97),
    "write-heavy": (10, 15, 85, 95),
    "churn": (30, 40, 70, 95),
    "metadata-heavy": (10, 50, 55, 60),
}


STREAM_STEP = 0x9e3779b97f4a7c15


def stream_word(seed):
    mask = (1 << 64) - 1
    x = (seed + STREAM_STEP) & mask
    x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9) & mask
    x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & mask
    return x ^ (x >> 31)


def scheduled_op(workload, seed, sequence):
    if workload == "put-get":
        return "PUT"
    if workload == "head-get":
        return "HEAD"
    roll = stream_word(seed ^ sequence) % 100
    return ("GET", "HEAD", "PUT", "DELETE", "LIST")[bisect_right(MIX_CUTOFFS[workload["mix"]], roll)]


def validate_slots(rows, manifest, schedule, ends):
    # Workers own disjoint stripes and execute serially. Only successful
    # mutations change the vacant stack, even if a follow-up GET fails.
    seed = (schedule["partition"]["mix_seed"] if "partition" in schedule
            else manifest["dataset"]["seed"])
    workers = schedule["concurrency"]
    objects = manifest["dataset"]["objects"]
    if not 1 <= workers <= min(256, objects):
        raise ValueError("invalid worker count")
    vacant = [[] for _ in range(workers)]
    deleted = set()
    retired = set()
    for row in sorted(rows, key=lambda r: r["sequence"]):
        seq, key = row["sequence"], row["index"]
        worker = key % workers
        stack = vacant[worker]
        workload = schedule["phases"][bisect_right(ends, seq)]["workload"]
        op = scheduled_op(workload, seed, seq)
        if len(stack) == len(range(worker, objects, workers)) and workload != "head-get":
            op = "PUT"
        if worker in retired or op != row["op"]:
            raise ValueError("mutation incompatible with seeded arrival")
        if op == "PUT" and stack:
            if key != stack[-1]:
                raise ValueError("PUT did not refill the next vacant slot")
        elif key in deleted:
            raise ValueError("mutation of a vacant slot")
        if row["error"] is not None:
            retired.add(worker)
        elif op == "DELETE":
            stack.append(key)
            deleted.add(key)
        elif stack:
            deleted.remove(stack.pop())


def validate_phase(workload, stats):
    """Reconcile outcomes and return the number of follow-ups skipped at the deadline."""
    operations = stats["operations"]
    dispatched = stats["dispatched"]
    failed = stats["failed"]
    if (any(type(n) is not int or n < 0 for n in (dispatched, failed, stats["completed"]))
            or stats["completed"] != dispatched or failed > dispatched):
        raise ValueError("invalid workflow counts")
    for counts in operations.values():
        totals = (counts["completed"], counts["succeeded"], *counts["errors"].values())
        if (any(type(n) is not int or n < 0 for n in totals)
                or counts["completed"] != counts["succeeded"] + sum(counts["errors"].values())):
            raise ValueError("operation outcomes disagree with totals")
    if workload not in ("put-get", "head-get"):
        if (sum(op["completed"] for op in operations.values()) != dispatched
                or sum(op["succeeded"] for op in operations.values()) != dispatched - failed):
            raise ValueError("operation outcomes disagree with mixed actions")
        return 0

    first = "PUT" if workload == "put-get" else "HEAD"
    empty = dict(completed=0, succeeded=0, verified=0)
    initial = operations.get(first, empty)
    follow = operations.get("GET", empty)
    # Only a successful first request can start a GET. The run deadline
    # can expire between them, failing the action without a GET sample.
    expired = initial["succeeded"] - follow["completed"]
    first_errors = initial["completed"] - initial["succeeded"]
    get_errors = follow["completed"] - follow["succeeded"]
    if (set(operations) - {first, "GET"} or initial["completed"] != dispatched
            or expired < 0
            or failed != first_errors + get_errors + expired
            or type(follow["verified"]) is not int or follow["verified"] != follow["succeeded"]):
        raise ValueError("inconsistent workflow failures or missing verified GET")
    return expired


def validate_deadline_dispatches(report, schedule, part, ends, expired):
    trace = report.get("deadline_dispatches")
    if not any(expired):
        if trace is not None:
            raise ValueError("unexpected deadline dispatch evidence")
        return
    if (report["elapsed_us"] < schedule["max_seconds"] * 1_000_000
            or not isinstance(trace, list)):
        raise ValueError("missing verified GET without deadline dispatch evidence")

    workers = schedule["concurrency"]
    mutations = {row["sequence"]: row for row in report["mutations"]}
    dispatched = [0] * len(ends)
    skipped = [0] * len(ends)
    seen = set()
    last = {}
    terminal = {}
    for row in trace:
        seq, worker, skip = row["sequence"], row["worker"], row["skipped_get"]
        if (type(seq) is not int or not 0 <= seq < ends[-1] or seq in seen
                or seq % part["clients"] != part["index"]
                or type(worker) is not int or not 0 <= worker < workers or type(skip) is not bool):
            raise ValueError("invalid deadline dispatch")
        seen.add(seq)
        phase = bisect_right(ends, seq)
        dispatched[phase] += 1
        last[worker] = max(seq, last.get(worker, -1))
        mutation = mutations.pop(seq, None)
        if mutation and mutation["index"] % workers != worker:
            raise ValueError("deadline dispatch disagrees with mutation worker")
        if skip:
            workload = schedule["phases"][phase]["workload"]
            if (worker in terminal or workload not in ("put-get", "head-get")
                    or (workload == "put-get" and (not mutation or mutation["error"] is not None))):
                raise ValueError("invalid deadline skip")
            skipped[phase] += 1
            terminal[worker] = seq

    if mutations or skipped != expired or dispatched != [p["dispatched"] for p in report["phases"]]:
        raise ValueError("deadline dispatches disagree with phase outcomes")
    # Trace order is completion order. Workers are serial, so compare the
    # global arrival numbers even when another worker completed out of order.
    if any(last[worker] != seq for worker, seq in terminal.items()):
        raise ValueError("worker dispatched after a deadline skip")


def validate_mutations(report, manifest, schedule):
    if "mutation_run" not in schedule:
        if "mutations" in report:
            raise ValueError("unexpected mutation records")
        return
    run = schedule["mutation_run"]
    if (report["manifest"] != manifest or report["config"] != schedule
            or not isinstance(run, str) or not re.fullmatch("[0-9a-f]{32}", run)):
        raise ValueError("wrong mutation run or manifest")
    part = schedule.get("partition", dict(clients=1, index=0))
    if not 0 <= part["index"] < part["clients"]:
        raise ValueError("invalid mutation partition")
    ends = list(accumulate(p["arrivals"] for p in schedule["phases"]))
    if not ends or not 1 <= ends[-1] <= 100_000 or not isinstance(report.get("mutations"), list):
        raise ValueError("missing mutation records or invalid run size")
    expired = []
    expected = Counter()
    for phase, (spec, stats) in enumerate(zip(schedule["phases"], report["phases"], strict=True)):
        if spec["name"] != stats["name"]:
            raise ValueError("wrong mutation phase")
        expired.append(validate_phase(spec["workload"], stats))
        for op in ("PUT", "DELETE"):
            if op not in stats["operations"]:
                continue
            counts = stats["operations"][op]
            expected[phase, op, None] += counts["succeeded"]
            for error, count in counts["errors"].items():
                expected[phase, op, error] += count
    observed = Counter()
    seen = set()
    requests = set()
    for row in report["mutations"]:
        seq = row["sequence"]
        key = row["index"]
        request = row["request_id"]
        if (type(seq) is not int or not 0 <= seq < ends[-1] or seq in seen
                or seq % part["clients"] != part["index"] or row["id"] != f"{run}-{seq}"
                or type(row["attempt"]) is not int or row["attempt"] != 1
                or type(key) is not int or not 0 <= key < manifest["dataset"]["objects"]
                or row["op"] not in ("PUT", "DELETE")
                or not isinstance(request, str) or not request.strip() or request in requests):
            raise ValueError("invalid or uncorrelated mutation attempt")
        seen.add(seq)
        requests.add(request)
        observed[bisect_right(ends, seq), row["op"], row["error"]] += 1
    if expected != observed:
        raise ValueError("mutation attempts disagree with phase outcomes")
    validate_slots(report["mutations"], manifest, schedule, ends)
    validate_deadline_dispatches(report, schedule, part, ends, expired)
