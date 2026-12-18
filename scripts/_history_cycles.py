# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Evaluate repeated storage returns on one cluster and one S3 history."""

import json
from pathlib import Path
import sys

import _history_storage as storage


def load_evidence(root, count):
    run = storage.load(root / "history-cycles", "run")
    history = storage.load(root / "history-cycles", "history")
    cycles = []
    for cycle in range(1, count + 1):
        directory = root / f"cycle-{cycle}"
        cycles.append((storage.load(directory, "scenario"),
                       {phase: storage.load(directory, phase) for phase in storage.PHASES}))
    return run, history, cycles


def attempt_correspondence(run, history):
    """Every physical attempt must have one invocation, finish and observation."""
    invokes = {}
    finishes = {}
    blockers = []
    for position, event in enumerate(history["events"], start=1):
        if event["event"] not in ("invoke", "finish"):
            blockers.append(f"unexpected history event at position {position}")
            continue
        target = invokes if event["event"] == "invoke" else finishes
        if event["id"] in target:
            blockers.append(f"duplicate {event['event']} for attempt {event['id']}")
        target[event["id"]] = (position, event)
    observations = {}
    for attempt in run["observations"]["attempts"]:
        identifier = attempt["id"]
        if identifier in observations:
            blockers.append(f"duplicate observation for attempt {identifier}")
        observations[identifier] = attempt
    invocation_order = list(invokes)
    observation_order = [attempt["id"] for attempt in run["observations"]["attempts"]]
    if observation_order != invocation_order:
        blockers.append("observation order differs from history invocation order")
    for identifier in sorted(set(invokes) | set(finishes) | set(observations)):
        if identifier not in invokes or identifier not in finishes or identifier not in observations:
            blockers.append(f"attempt {identifier} lacks invocation, finish or observation")
            continue
        invoke_position, _ = invokes[identifier]
        finish_position, finish = finishes[identifier]
        attempt = observations[identifier]
        if (invoke_position >= finish_position or
                attempt["finish_event"] != finish_position or
                attempt["start_ns"] > attempt["end_ns"]):
            blockers.append(f"attempt {identifier} has inconsistent event order or interval")
        outcome = finish["outcome"]
        status = outcome.get("status") if outcome["kind"] == "http" else None
        if attempt["status"] != status:
            blockers.append(f"attempt {identifier} status differs from history finish")
    for previous_id, current_id in zip(invocation_order, invocation_order[1:]):
        if (previous_id not in finishes or previous_id not in observations or
                current_id not in observations):
            continue
        if finishes[previous_id][0] >= invokes[current_id][0]:
            blockers.append(f"attempt {current_id} invoked before {previous_id} finished")
        if observations[previous_id]["end_ns"] > observations[current_id]["start_ns"]:
            blockers.append(f"attempt {current_id} overlaps preceding attempt {previous_id}")
    return blockers


def completed_writes(run, history, cycle, snapshot, bucket):
    """Recover the new key/PG set from HTTP PUTs and committed metadata."""
    cuts = run["phase_barriers"]
    start = cuts[f"cycle-{cycle - 1}-written"]["released_ns"] if cycle > 1 else 0
    end = cuts[f"cycle-{cycle}-written"]["drained_ns"]
    invokes = {event["id"]: event for event in history["events"] if event["event"] == "invoke"}
    finishes = {event["id"]: event["outcome"] for event in history["events"]
                if event["event"] == "finish"}
    writes = {}
    blockers = []
    for attempt in run["observations"]["attempts"]:
        if attempt["end_ns"] <= start or attempt["start_ns"] >= end:
            continue
        if not start <= attempt["start_ns"] <= attempt["end_ns"] <= end:
            blockers.append(f"attempt {attempt['id']} crosses a cycle boundary")
            continue
        invocation = invokes.get(attempt["id"])
        if invocation is None:
            blockers.append(f"attempt {attempt['id']} lacks a history invocation")
            continue
        if invocation["request"]["method"] != "PUT":
            continue
        outcome = finishes.get(attempt["id"])
        if (invocation["bucket"] != bucket or attempt["status"] != 200
                or attempt["issue"] is not None or outcome is None
                or outcome["kind"] != "http" or outcome["status"] != 200):
            blockers.append(f"PUT {attempt['id']} lacks a complete success")
            continue
        key = invocation["key"]
        if key in writes:
            blockers.append(f"PUT {attempt['id']} writes {key} twice")
            continue
        pgs = {row[3] for store in snapshot["stores"].values()
               for row in store["segments"] if row[0] == key}
        if len(pgs) != 1:
            blockers.append(f"PUT {attempt['id']} has no unique data PG")
            continue
        pg = pgs.pop()
        if not storage.placed(snapshot, key, pg):
            blockers.append(f"PUT {attempt['id']} lacks complete shard placement")
            continue
        writes[key] = pg
    return writes, blockers


def evaluate_evidence(run, history, cycles, status, final_processes):
    count = len(cycles)
    if run["format"] != "s3-storage-cycles-run-v1" or run["cycles"] != count:
        raise ValueError("recorder format or cycle count mismatch")
    correspondence_blockers = attempt_correspondence(run, history)
    reports = []
    snapshots = {}
    issues = {}
    boundaries = []
    retained_blockers = {}
    incarnation_blockers = []
    expected_retained = {}
    last_serving_incarnation = None
    previous = None
    for cycle, (scenario, current) in enumerate(cycles, start=1):
        recorded = scenario["trial"]["retained"]
        recorded_keys = [entry[0] for entry in recorded]
        retained_issues = []
        if len(recorded_keys) != len(set(recorded_keys)):
            retained_issues.append("duplicate retained key")
        if {tuple(entry) for entry in recorded} != set(expected_retained.items()):
            retained_issues.append("retained keys or PGs differ from preceding successful PUTs")
        if retained_issues:
            retained_blockers[f"cycle-{cycle}"] = retained_issues
        cycle_run = dict(run)
        cycle_run["phase_barriers"] = {
            name: run["phase_barriers"][f"cycle-{cycle}-{name}"]
            for name in ("prepared", "outage", "validated", "written")
        }
        report = storage.evaluate(current, scenario, cycle_run, history["events"],
                                  current["after_writes"]["participants"], status)
        expected_post = [(scenario["trial"][key], method)
                         for key in ("affected_after", "control_after")
                         for method in ("PUT", "GET")]
        post_valid, post_ids = storage.phase_attempts(
            cycle_run, history["events"], "validated", "written", expected_post)
        post_blockers = []
        if not post_valid:
            post_blockers.append("post-validation PUT/GET sequence missing or outside phase")
        by_id = {attempt["id"]: attempt for attempt in run["observations"]["attempts"]}
        if any(by_id[identifier]["status"] != 200 or by_id[identifier]["issue"] is not None
               for identifier in post_ids):
            post_blockers.append("post-validation request lacked a complete success")
        report["post_validation"] = {"attempts": post_ids, "blockers": post_blockers}
        report["passed"] = report["passed"] and not post_blockers
        report["cycle"] = cycle
        reports.append(report)
        for phase in storage.PHASES:
            name = f"cycle-{cycle}-{phase}"
            sample = current[phase]
            snapshots[name] = sample
            issues[name] = []
            if storage.serving(sample):
                observed = storage.incarnation(sample)
                if (last_serving_incarnation is not None
                        and observed < last_serving_incarnation):
                    incarnation_blockers.append(
                        f"{name} storage incarnation regressed from "
                        f"{last_serving_incarnation} to {observed}")
                last_serving_incarnation = observed
        if previous is not None:
            prior = previous["after_writes"]
            before = current["before"]
            problem = []
            boundary_run = {"observations": run["observations"], "phase_barriers": {
                "previous": run["phase_barriers"][f"cycle-{cycle - 1}-written"],
                "prepared": run["phase_barriers"][f"cycle-{cycle}-prepared"],
            }}
            expected_puts = [(scenario["trial"][key], "PUT")
                             for key in ("affected", "control")]
            expected_calls, attempt_ids = storage.phase_attempts(
                boundary_run, history["events"], "previous", "prepared", expected_puts)
            if not expected_calls:
                problem.append("unexpected S3 attempts between cycles")
            if prior["end_ns"] >= before["start_ns"]:
                problem.append("cycle observations overlap or run backwards")
            if prior["participants"] != before["participants"]:
                problem.append("participant changed between cycles")
            if (storage.incarnation(prior) is None or
                    storage.incarnation(prior) != storage.incarnation(before)):
                problem.append("storage incarnation changed between cycles")
            if prior["disk"] != before["disk"]:
                problem.append("victim disk changed between cycles")
            if (before["metrics_start"].get("request_start_total")
                    != prior["metrics"].get("request_start_total", -1) + len(expected_puts)):
                problem.append("unexpected request count between cycles")
            if prior["metrics"].get("inflight_requests") != 0 or before["metrics_start"].get("inflight_requests") != 0:
                problem.append("inflight requests at cycle boundary")
            for metric in storage.SHARD_COUNTERS:
                if prior["metrics"].get(metric) != before["metrics_start"].get(metric):
                    problem.append(f"{metric} changed between cycles")
            for key in expected_retained:
                if prior["shards"].get(key) != before["shards"].get(key):
                    problem.append(f"retained {key} changed between cycles")
            boundaries.append({"after_cycle": cycle - 1, "before_cycle": cycle,
                               "setup_attempts": attempt_ids, "blockers": problem})
        previous = current
        new_writes, write_blockers = completed_writes(
            run, history, cycle, current["after_writes"], scenario["trial"]["bucket"])
        if set(new_writes) & set(expected_retained):
            write_blockers.append("rewrote an earlier retained key")
        report["write_blockers"] = write_blockers
        report["passed"] = report["passed"] and not write_blockers
        expected_retained.update(new_writes)

    storage.check_log_progress(snapshots, issues, storage.acting)
    log_blockers = {name: blockers for name, blockers in issues.items() if blockers}
    final_ok = final_processes == previous["after_writes"]["participants"]
    passed = (status == 0 and run["recorder_passed"] and
              not correspondence_blockers and
              all(report["passed"] for report in reports) and
              all(not boundary["blockers"] for boundary in boundaries) and
              not retained_blockers and not incarnation_blockers and
              not log_blockers and final_ok)
    return dict(format="s3-storage-cycles-result-v1", passed=passed,
                recorder_exit_code=status, recorder_passed=run["recorder_passed"],
                cycles=reports, boundaries=boundaries,
                attempt_correspondence_blockers=correspondence_blockers,
                retained_blockers=retained_blockers,
                incarnation_blockers=incarnation_blockers,
                cross_cycle_log_blockers=log_blockers,
                participants=final_processes, participants_ok=final_ok)


def evaluate(root, count, status, final_processes):
    return evaluate_evidence(*load_evidence(root, count), status, final_processes)


def main(root, count, status, pids):
    final_processes = storage.participants(pids)
    try:
        report = evaluate(root, count, status, final_processes)
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        report = dict(format="s3-storage-cycles-result-v1", passed=False,
                      recorder_exit_code=status, participants=final_processes,
                      evidence_error=str(error))
    for cycle in report.get("cycles", []):
        directory = root / f"cycle-{cycle['cycle']}"
        (directory / "result.json").write_text(json.dumps(cycle, indent=2) + "\n")
    target = root / "history-cycles" / "result.json"
    target.write_text(json.dumps(report, indent=2) + "\n")
    print(f"{target}: passed={report['passed']}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4:]))
