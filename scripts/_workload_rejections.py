# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Post-tail generation evidence for a fresh fixture with serial ownership of each key."""

import json
import re
import subprocess
import tempfile
import time


def expected_states(report):
    # A failed write retires its worker. A rejected refill must still be
    # absent, which is different from a live, untagged seeded object.
    if not any(a["error"] == "SlowDown" for a in report["mutations"]):
        return {}
    seeded = dict(state="live", marker=None)
    states = {}
    rejected = {}
    for attempt in sorted(report["mutations"], key=lambda a: a["sequence"]):
        index = attempt["index"]
        if attempt["error"] == "SlowDown":
            rejected[index] = states.get(index, seeded)
        elif attempt["error"] is None:
            states[index] = (dict(state="live", marker=attempt["id"]) if attempt["op"] == "PUT"
                             else dict(state="absent"))
    return rejected


def observe(client, manifest, run, indexes, timeout=120, *, env=None):
    # The child flushes one JSON line per completed GET. A file preserves
    # even lines written just before subprocess.run kills a timed-out child.
    with tempfile.TemporaryFile() as output:
        batch = dict(before_ns=time.monotonic_ns())
        try:
            subprocess.run([client, "observe", manifest, run], input=json.dumps(indexes).encode(),
                           stdout=output, timeout=timeout, check=True, env=env)
        except subprocess.TimeoutExpired:
            batch["error"] = "observation_timeout"
        except subprocess.CalledProcessError:
            batch["error"] = "observation_failed"
        batch["after_ns"] = time.monotonic_ns()
        output.seek(0)
        try:
            header = json.loads(output.readline())
            result = dict(run=header["run"], manifest=header["manifest"], reads=[])
            batch["result"] = result
            for line in output:
                if not line.endswith(b"\n"):
                    raise ValueError("interrupted observation")
                result["reads"].append(json.loads(line))
        except (KeyError, TypeError, ValueError):
            batch.setdefault("error", "observation_failed")
        return batch


def capture(args, schedules, launches):
    observations = {}
    for name, (manifest, _) in schedules.items():
        try:
            report = json.loads((args.output / f"{name}.json").read_text())
            indexes = sorted(expected_states(report))
            if not indexes:
                continue
            run = launches[name]["schedule"]["mutation_run"]
            observations[name] = observe(args.client, manifest, run, indexes)
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
            # Always close the history. An unavailable GET must not obscure
            # independent evidence that a rejected request published.
            observations[name] = dict(error="observation_failed")
    return observations


def verify(launches, reports, observations, earliest_ns, latest_ns, *, requests=None):
    issues = set()
    expected = {}
    if requests is None:
        requests = set()
    for name, report in reports.items():
        try:
            for attempt in report["mutations"]:
                if isinstance(attempt, dict) and isinstance(attempt.get("request_id"), str):
                    requests.add(attempt["request_id"])
            expected[name] = expected_states(report)
        except (KeyError, TypeError, ValueError):
            issues.add("incomplete_rejection_reads")
    clients = {name for name, states in expected.items() if states}
    verified = 0
    if not isinstance(observations, dict) or set(observations) != clients:
        issues.add("incomplete_rejection_reads")
    for name in sorted(clients):
        try:
            batch = observations[name]
            before, after = batch["before_ns"], batch["after_ns"]
            result = batch["result"]
            launch = launches[name]
            manifest = launch["manifest"]
            reads = result["reads"]
            if (type(before) is not int or type(after) is not int
                    or not earliest_ns <= before < after <= latest_ns
                    or result["run"] != launch["schedule"]["mutation_run"]
                    or result["manifest"] != manifest or not isinstance(reads, list)):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            issues.add("incomplete_rejection_reads")
            continue
        if "error" in batch or len(reads) != len(expected[name]):
            issues.add("incomplete_rejection_reads")
        # A partial batch still provides evidence about the completed prefix.
        for index, read in zip(sorted(expected[name]), reads):
            if not isinstance(read, dict):
                issues.add("incomplete_rejection_reads")
                continue
            request = read.get("request_id")
            if (type(read.get("index")) is not int or read["index"] != index
                    or not isinstance(request, str) or not re.fullmatch(r"[0-9A-Z]{16}", request)
                    or request in requests):
                issues.add("incomplete_rejection_reads")
                continue
            requests.add(request)
            if read.get("state") == "failed":
                if read.get("error") in ("PayloadMismatch", "LengthMismatch"):
                    issues.add("rejected_payload_mismatch")
                else:
                    issues.add("rejection_get_failed")
                continue
            wanted = dict(expected[name][index], index=index, request_id=request)
            if wanted["state"] == "live":
                wanted["verified_bytes"] = manifest["dataset"]["object_bytes"]
            if read != wanted or ("verified_bytes" in read and type(read["verified_bytes"]) is not int):
                issues.add("rejected_generation_mismatch")
            else:
                verified += 1
    return dict(expected=sum(map(len, expected.values())), verified=verified), issues
