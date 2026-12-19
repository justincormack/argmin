# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Observe two spare replacements on one cluster and one S3 history."""

import json
from pathlib import Path
import sys
import time

import _history_cycles as cycles
import _history_spare as spare
from _history_authority import authority, clock_refusal, observe
from _history_storage import (METRICS, SAMPLES, SHARD_COUNTERS, load,
                              maintenance_checks, maintenance_writes, participants, phase_attempts)

PHASES = spare.PHASES
TARGETS = ([1, 2, 3], [0, 2, 3])
MAX_SETTLING_POLL_GAP_MS = 1500  # The observer polls every 500 ms; allow snapshot overhead.


def committed_time(sample):
    current = authority(sample)
    if current is None:
        return None
    value = sample["voters"][current["leader"]].get("committed_timestamp_high_water_ms", "")
    return int(value) if value.isdecimal() else None


def serving_on(sample, owners, incarnations=None):
    routes = sample["routes"]
    if set(routes) != {str(pg) for pg in range(8)} or set(sample["nodes"]) != {"0", "1", "2", "3"}:
        return False
    epochs = {route["epoch"] for route in routes.values()}
    now = committed_time(sample)
    return (now is not None and len(epochs) == 1 and all(
        route["state"] == "Active" and route["serving"] == "true"
        and sorted(route["acting_set"]) == owners
        and int(route["primary"]) in owners for route in routes.values())
        and all(sample["nodes"][str(node)].get("lease_deadline_ms", "").isdecimal()
                and int(sample["nodes"][str(node)]["lease_deadline_ms"]) > now
                and sample["nodes"][str(node)].get("incarnation", "").isdecimal()
                for node in owners)
        and all(sample["nodes"][node]["incarnation"] == incarnation
                for node, incarnation in (incarnations or {}).items()))


def keys_before(trial):
    return [(trial["affected"], 0), (trial["control"], 7),
            *[(key, pg) for key, pg in trial["retained"]]]


def segment_identity(sample, key, pg):
    route = sample["routes"].get("3")
    if not route or len(route.get("acting_set", [])) != 3:
        return None
    rows = []
    for node in route["acting_set"]:
        store = sample["stores"].get(f"3/{node}")
        if store is None:
            return None
        matches = [row for row in store["segments"] if row[0] == key]
        if len(matches) != 1 or matches[0][3] != pg:
            return None
        # SQLite returns tuples and BLOBs; saved JSON contains lists and hex.
        rows.append(tuple(value.hex() if isinstance(value, bytes) else value
                          for value in matches[0]))
    return rows[0] if all(row == rows[0] for row in rows) else None


def recovery_blockers(sample, owners, sources, incarnations=None):
    issues = []
    if not serving_on(sample, owners, incarnations):
        issues.append("replacement placement unavailable")
    for pg in range(8):
        states = [sample["stores"][f"{pg}/{node}"] for node in owners]
        if (not states[0]["applied"] or any(
                state["applied"] != states[0]["applied"]
                or state["segments"] != states[0]["segments"] for state in states)):
            issues.append(f"PG {pg} replicas disagree")
    for store, state in sample["stores"].items():
        if state["work"]:
            issues.append(f"{store} outstanding work")
    for name in METRICS:
        if name.endswith("_depth") and any(sample[point].get(name) != 0 for point in SAMPLES):
            issues.append(name)
    for key, pg, source in sources:
        identity = segment_identity(source, key, pg)
        if identity is None or segment_identity(sample, key, pg) != identity:
            issues.append(f"{key} missing or changed active metadata segment")
        if not spare.placed(source, sample["shards"].get(key, []), key, pg,
                            sample["routes"].get(str(pg))):
            issues.append(f"{key} missing or changed shard on replacement")
    if any(maintenance_writes(sample["metrics_start"], sample["metrics"]).values()):
        issues.append("maintenance counters changed during snapshot")
    return issues


def observe_replacement(directory, binary, endpoint, scenario, stop_status, pids):
    cycle = scenario["cycle"]
    owners = TARGETS[cycle - 1]
    trial = scenario["trial"]
    before, down = [load(directory, phase) for phase in ("before", "down")]
    sources = [(key, pg, before) for key, pg in keys_before(trial)]
    deadline = down["start_ns"] + scenario["budget"]["deadline_ms"] * 1_000_000
    settled = previous = last_at = None
    with (directory / "transitions.jsonl").open("x") as log:
        while True:
            now = time.monotonic_ns()
            if last_at is not None and now - last_at > MAX_SETTLING_POLL_GAP_MS * 1_000_000:
                settled = None
            final = now + 1_000_000_000 >= deadline
            if final or (settled and now - settled >= scenario["budget"]["settle_ms"] * 1_000_000):
                sample = spare.snapshot(directory.parent, binary, endpoint, trial, stop_status, pids)
                gap_after = (last_at is not None and sample["at_ns"] - last_at
                             > MAX_SETTLING_POLL_GAP_MS * 1_000_000)
                issues = recovery_blockers(sample, owners, sources)
                if (final or sample["end_ns"] >= deadline
                        or (not issues and not gap_after and sample["routes"] == previous)):
                    return sample
                if gap_after:
                    issues.append("settling observation gap")
                sample["blockers"] = issues
                sample["stores"] = {name: {"applied": state["applied"]}
                                    for name, state in sample["stores"].items()}
                del sample["shards"]
            else:
                sample = observe(directory.parent, binary)
                gap_after = (last_at is not None and sample["at_ns"] - last_at
                             > MAX_SETTLING_POLL_GAP_MS * 1_000_000)
            if gap_after or not serving_on(sample, owners):
                settled = None
            elif settled is None or previous != sample["routes"]:
                settled = sample["at_ns"]
            previous = sample["routes"]
            last_at = sample["at_ns"]
            print(json.dumps(sample, default=bytes.hex), file=log, flush=True)
            time.sleep(0.5)


def calls(run, events, opening, closing, expected):
    cuts = run["phase_barriers"]
    local = {"phase_barriers": {"open": {"released_ns": opening},
                                "close": {"drained_ns": cuts[closing]["drained_ns"]}},
             "observations": run["observations"]}
    return phase_attempts(local, events, "open", "close", expected)


def observed_writes(run, history, snapshot, start, end, bucket, epoch_bounds):
    invokes = {e["id"]: e for e in history["events"] if e["event"] == "invoke"}
    finishes = {e["id"]: e["outcome"] for e in history["events"] if e["event"] == "finish"}
    writes = {}
    issues = []
    for attempt in run["observations"]["attempts"]:
        if not start <= attempt["start_ns"] <= attempt["end_ns"] <= end:
            continue
        event = invokes.get(attempt["id"])
        if event is None:
            issues.append(f"attempt {attempt['id']} lacks a history invocation")
            continue
        if event["request"]["method"] != "PUT":
            continue
        outcome = finishes.get(attempt["id"])
        if (event["bucket"] != bucket or attempt["status"] != 200 or attempt["issue"] is not None
                or outcome is None or outcome["kind"] != "http" or outcome["status"] != 200):
            issues.append(f"PUT {attempt['id']} lacks a complete success")
            continue
        key = event["key"]
        pgs = {row[3] for store in snapshot["stores"].values()
               for row in store["segments"] if row[0] == key}
        if len(pgs) != 1 or key in writes:
            issues.append(f"PUT {attempt['id']} lacks unique key and PG")
            continue
        pg = pgs.pop()
        identity = segment_identity(snapshot, key, pg)
        if identity is None:
            issues.append(f"PUT {attempt['id']} lacks active metadata segment")
            continue
        bounds = epoch_bounds.get(key)
        if bounds is None or not bounds[0] <= identity[4] <= bounds[1]:
            issues.append(f"PUT {attempt['id']} has an unobserved placement epoch")
        if not spare.placed(snapshot, snapshot["shards"].get(key, []), key, pg,
                            snapshot["routes"].get(str(pg))):
            issues.append(f"PUT {attempt['id']} lacks complete shard placement")
        writes[key] = pg
    return writes, issues


def placement_epoch_blockers(samples):
    issues = []
    previous = None
    for name, sample in samples:
        routes = sample["routes"]
        if not routes:
            continue
        values = {route.get("epoch") for route in routes.values()}
        if (set(routes) != {str(pg) for pg in range(8)} or len(values) != 1
                or not isinstance(next(iter(values)), str)
                or not next(iter(values)).isdecimal()):
            issues.append(f"{name} has an incoherent placement epoch")
            continue
        epoch = int(values.pop())
        if previous is not None and epoch < previous:
            issues.append(f"{name} placement epoch regressed from {previous} to {epoch}")
        previous = epoch
    return issues


def cycle_report(cycle, scenario, snapshots, transitions, run, history, prior_writes,
                 setup_lower, incarnation):
    trial = scenario["trial"]
    victim = scenario["victim"]
    name = f"storage{victim}"
    owners = TARGETS[cycle - 1]
    before, down, outage, closed, reads, writes = [snapshots[p] for p in PHASES]
    old_process = before["participants"][name]
    full_transitions = [sample for sample in transitions
                        if "start_ns" in sample or "stores" in sample or "blockers" in sample]
    stopped = old_process["alive"] and all(
        sample.get("stop_status") == 143
        and sample.get("participants", {}).get(name) == dict(old_process, alive=False)
        for sample in (down, outage, *full_transitions, closed, reads, writes))
    survivor_roles = [role for role in spare.ROLES if role != name]
    survivors = all(before["participants"][role]["alive"] for role in survivor_roles) and all(
        sample["participants"][role] == before["participants"][role]
        for sample in [*snapshots.values(), *[item for item in transitions if "participants" in item]]
        for role in survivor_roles)
    expected_start = TARGETS[0] if cycle == 2 else None
    before_placement = (serving_on(before, expected_start, {"0": incarnation}) if cycle == 2
                        else spare.serving(before, False))
    original_authority = authority(before)
    observed = [before, down, outage, *transitions, closed, reads, writes]
    named_observed = [("before", before), ("down", down), ("outage", outage)]
    named_observed.extend((f"transition-{index}", sample)
                          for index, sample in enumerate(transitions, 1))
    named_observed.extend((phase, snapshots[phase]) for phase in PHASES[3:])
    clock_error = spare.leadership.leadership_error(observed)
    stable = bool(original_authority) and not clock_error and all(
        authority(sample) == original_authority and not clock_refusal(sample)
        for sample in observed)
    sources = [(key, pg, before) for key, pg in keys_before(trial)]
    blockers = {phase: [] for phase in PHASES}
    blockers["quiet_end"].extend(placement_epoch_blockers(named_observed))
    if cycle == 2:
        for index, sample in enumerate(observed):
            node = sample.get("nodes", {}).get("0")
            if (node is None and sample.get("routes")) or (node is not None
                    and node.get("incarnation") != incarnation):
                blockers["before"].append(f"observation {index} lost readmitted incarnation")
    if cycle == 2:
        blockers["before"].extend(recovery_blockers(before, expected_start, sources,
                                                     {"0": incarnation}))
    for phase in ("quiet_end", "after_reads", "after_writes"):
        blockers[phase].extend(recovery_blockers(snapshots[phase], owners, sources,
                                                 {"0": incarnation} if cycle == 2 else None))
    for key, pg, source in sources:
        for phase in ("down", "outage"):
            if not spare.placed(source, snapshots[phase]["shards"].get(key, []), key, pg,
                                source["routes"].get(str(pg))):
                blockers[phase].append(f"{key} original shard changed during outage")
    changes, read_progress, delayed, pending, late, read_change = maintenance_checks(snapshots, blockers)
    if not all(spare.placed(writes, writes["shards"].get(trial[key], []), trial[key], pg,
                            writes["routes"].get(str(pg)))
               for key, pg in (("affected_after", 0), ("control_after", 7))):
        blockers["after_writes"].append("post-replacement write lacks complete placement")
    prefix = f"cycle-{cycle}-"
    cuts = run["phase_barriers"]
    start = cuts[f"cycle-{cycle - 1}-written"]["released_ns"] if cycle == 2 else 0
    setup = [(trial[key], "PUT") for key in ("affected", "control")]
    validation = [(trial[key], method) for key in ("affected", "control")
                  for method in ("GET", "HEAD")]
    validation.extend((key, method) for key, _ in trial["retained"] for method in ("GET", "HEAD"))
    post = [(trial[key], method) for key in ("affected_after", "control_after")
            for method in ("PUT", "GET")]
    sequence = {}
    for stage, opening, closing, expected in (
            ("setup", start, prefix + "prepared", setup),
            ("outage", cuts[prefix + "prepared"]["released_ns"], prefix + "outage", []),
            ("validation", cuts[prefix + "outage"]["released_ns"], prefix + "validated", validation),
            ("post", cuts[prefix + "validated"]["released_ns"], prefix + "written", post)):
        valid, ids = calls(run, history["events"], opening, closing, expected)
        sequence[stage] = dict(valid=valid, attempt_ids=ids)
    base = before["metrics"]["request_start_total"]
    counts = {"before": base, "down": base, "outage": base, "quiet_end": base,
              "after_reads": base + len(validation),
              "after_writes": base + len(validation) + len(post)}
    unexpected_traffic = [phase for phase in PHASES
                          if any(snapshots[phase][point]["request_start_total"] != counts[phase]
                                 or snapshots[phase][point]["inflight_requests"] != 0
                                 for point in SAMPLES)]
    for index, sample in enumerate(transitions, 1):
        if "metrics" in sample and any(sample[point]["request_start_total"] != base
                                       or sample[point]["inflight_requests"] != 0
                                       for point in SAMPLES):
            unexpected_traffic.append(f"transition-{index}")
    setup_epoch = int(before["routes"].get("0", {}).get("epoch", 0))
    post_lower = int(reads["routes"].get("0", {}).get("epoch", 0))
    post_upper = int(writes["routes"].get("0", {}).get("epoch", 0))
    bounds = {trial[key]: (setup_lower, setup_epoch) for key in ("affected", "control")}
    bounds.update({trial[key]: (post_lower, post_upper)
                   for key in ("affected_after", "control_after")})
    new_writes, write_blockers = observed_writes(
        run, history, writes, start, cuts[prefix + "written"]["drained_ns"],
        trial["bucket"], bounds)
    if new_writes != {trial[key]: pg for key, pg in (("affected", 0), ("control", 7),
                                                     ("affected_after", 0), ("control_after", 7))}:
        write_blockers.append("cycle successful PUT keys or PGs differ from trial")
    if set(new_writes) & set(prior_writes):
        write_blockers.append("cycle rewrote a retained key")
    if trial["retained"] != [[key, pg] for key, pg in prior_writes.items()]:
        write_blockers.append("retained keys or PGs differ from prior successful writes")
    duration = (closed["end_ns"] - down["start_ns"]) / 1e6
    activated = (serving_on(closed, owners, {"0": incarnation} if cycle == 2 else None)
                 and int(closed["routes"]["0"]["epoch"])
                 > int(before["routes"].get("0", {}).get("epoch", 0)))
    matching_samples = [closed]
    for sample in reversed(transitions):
        if (sample["routes"] != closed["routes"]
                or not serving_on(sample, owners, {"0": incarnation} if cycle == 2 else None)):
            break
        if (matching_samples[-1]["at_ns"] - sample["at_ns"]
                > MAX_SETTLING_POLL_GAP_MS * 1_000_000):
            break
        matching_samples.append(sample)
    matching_samples.reverse()
    settled_ms = (closed["at_ns"] - matching_samples[0]["at_ns"]) / 1e6
    observed_cadence = len(matching_samples) > 1
    settled = activated and settled_ms >= scenario["budget"]["settle_ms"] and observed_cadence
    if not activated:
        blockers["quiet_end"].append("spare activation unconfirmed")
    if not settled:
        blockers["quiet_end"].append("replacement settling interval unconfirmed")
    if duration > scenario["budget"]["deadline_ms"]:
        blockers["quiet_end"].append("replacement deadline exceeded")
    quiet_traffic = any(phase in ("before", "down", "outage", "quiet_end")
                        or phase.startswith("transition-") for phase in unexpected_traffic)
    exercised = (stopped and survivors and before_placement and stable
                 and sequence["outage"]["valid"] and not quiet_traffic)
    converged = (exercised and settled and not any(blockers[phase] for phase in PHASES[:5])
                 and not late and not read_change)
    passed = (converged and all(row["valid"] for row in sequence.values())
              and not write_blockers and not blockers["after_writes"]
              and not unexpected_traffic)
    return dict(cycle=cycle, passed=passed, fault="exercised" if exercised else "unexercised",
                victim=victim, initial_payload_primary=before["routes"].get("0", {}).get("primary"),
                activation=activated, settled=settled, settled_ms=settled_ms,
                settling_observations=len(matching_samples), settling_cadence=observed_cadence,
                observation_ms=duration, converged_before_reads=converged,
                authority=original_authority, stable_authority=stable,
                authority_error=clock_error, survivors=survivors,
                unexpected_traffic=unexpected_traffic, sequence=sequence,
                write_blockers=write_blockers, writes=new_writes, blockers=blockers,
                snapshot_maintenance_changes=changes, validation_read_changes=read_progress,
                post_validation_changes=delayed, post_validation_pending=pending,
                read_assistance="unresolved" if read_change or late else "no change observed")


def log_history_blockers(snapshots):
    """Check every full observation without requiring inactive spare stores."""
    issues = {}
    last = {}
    fingerprints = {}
    for name, sample in snapshots.items():
        problems = []
        if "stores" not in sample:
            issues[name] = ["missing replica observations"]
            continue
        for pg in range(8):
            route = sample["routes"].get(str(pg))
            active = set(route["acting_set"]) if route and route["serving"] == "true" else set()
            for node in range(4):
                store = f"{pg}/{node}"
                applied = sample["stores"].get(store, {}).get("applied")
                if not applied or len(applied) != 4 or None in applied:
                    if node in active:
                        problems.append(f"{store} missing applied state on active placement")
                    continue
                epoch, index, log_hash, digest = applied
                position = (epoch, index)
                if store in last and position < last[store]:
                    problems.append(f"{store} applied log regressed from {last[store]} to {position}")
                last[store] = position
                fingerprint = (log_hash, digest)
                if fingerprints.setdefault((pg, position), fingerprint) != fingerprint:
                    problems.append(f"{store} conflicting fingerprint at {position}")
        if problems:
            issues[name] = problems
    return issues


def authority_blockers(samples):
    if not samples:
        return ["no authority observations"]
    original = authority(samples[0][1])
    issues = [] if original else ["initial serving authority unconfirmed"]
    for name, sample in samples:
        if authority(sample) != original or clock_refusal(sample):
            issues.append(f"{name} changed or refused serving authority")
    error = spare.leadership.leadership_error([sample for _, sample in samples])
    if error:
        issues.append(error)
    return issues


def evaluate(root, status, processes):
    run = load(root / "history-spare-cycles", "run")
    history = load(root / "history-spare-cycles", "history")
    boundary = []
    if (run.get("format") != "s3-storage-spare-cycles-run-v1" or run.get("cycles") != 2
            or run.get("interventions")):
        boundary.append("recorder format, cycle count or intervention mismatch")
    try:
        correspondence = cycles.attempt_correspondence(run, history)
    except (ValueError, KeyError, TypeError, IndexError) as error:
        correspondence = [f"attempt correspondence evidence incomplete: {error}"]
    reports = []
    all_snapshots = {}
    timeline = []
    loaded = {}
    prior_writes = {}
    scheduled_attempts = 0
    try:
        readmission = load(root / "cycle-1", "readmission")
        readmitted = load(root / "cycle-1", "readmitted")
    except (OSError, ValueError, KeyError, TypeError) as error:
        readmission = readmitted = None
        boundary.append(f"readmission evidence unavailable: {error}")
    incarnation = readmission.get("new_incarnation") if readmission else None
    for cycle in (1, 2):
        if cycle == 2:
            if readmission:
                timeline.extend((f"readmission-{index}", sample)
                                for index, sample in enumerate(readmission.get("observations", []), 1))
            if readmitted:
                all_snapshots["readmitted"] = readmitted
                timeline.append(("readmitted", readmitted))
        directory = root / f"cycle-{cycle}"
        try:
            scenario = load(directory, "scenario")
            if scenario["cycle"] != cycle or scenario["victim"] != cycle - 1:
                raise ValueError("cycle identity or victim mismatch")
            snapshots = {phase: load(directory, phase) for phase in PHASES}
            transitions = [json.loads(line) for line in
                           (directory / "transitions.jsonl").read_text().splitlines()]
            loaded[cycle] = snapshots, transitions
            setup_lower = (int(snapshots["before"]["routes"].get("0", {}).get("epoch", 0))
                           if cycle == 1 else int((readmitted or {})["routes"].get("0", {}).get("epoch", 0)))
            report = cycle_report(cycle, scenario, snapshots, transitions, run, history,
                                  prior_writes, setup_lower, incarnation)
        except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
            report = dict(cycle=cycle, passed=False, fault="unexercised", writes={}, sequence={},
                          evidence_blockers=[str(error)])
        reports.append(report)
        scheduled_attempts += sum(len(item["attempt_ids"]) for item in report["sequence"].values())
        prior_writes.update(report["writes"])
        if cycle in loaded:
            snapshots, transitions = loaded[cycle]
            for phase in PHASES:
                if phase == "quiet_end":
                    for index, sample in enumerate(transitions, 1):
                        name = f"cycle-{cycle}-transition-{index}"
                        timeline.append((name, sample))
                        if "start_ns" in sample or "stores" in sample or "blockers" in sample:
                            all_snapshots[name] = sample
                name = f"cycle-{cycle}-{phase}"
                timeline.append((name, snapshots[phase]))
                all_snapshots[name] = snapshots[phase]
    if scheduled_attempts != len(run.get("observations", {}).get("attempts", [])):
        boundary.append("S3 attempts outside declared cycle phases")
    if readmission and readmitted and 1 in loaded and 2 in loaded:
        first_snapshots, first_transitions = loaded[1]
        stopped = [first_snapshots[phase] for phase in PHASES[1:3]]
        stopped.extend(first_transitions)
        stopped.extend(first_snapshots[phase] for phase in PHASES[3:])
        try:
            replayed = spare.assess_readmission(
                first_snapshots["before"], stopped, first_snapshots["after_writes"],
                readmission["observations"], readmission["observations"][-1])
            if readmission != replayed or readmission["classification"] != "readmitted_unplaced":
                boundary.append("node 0 readmission unconfirmed")
            first_end = first_snapshots["after_writes"]
            second_start = loaded[2][0]["before"]
            if (readmitted["end_ns"] >= second_start["start_ns"]
                    or readmitted["participants"] != second_start["participants"]
                    or readmitted["participants"]["storage0"] != readmission["restarted_process"]):
                boundary.append("second fault did not begin after stable readmission")
            for role in spare.ROLES:
                if role != "storage0" and readmitted["participants"].get(role) != first_end["participants"].get(role):
                    boundary.append(f"{role} changed during readmission")
            if (not serving_on(readmitted, TARGETS[0], {"0": incarnation})
                    or not serving_on(second_start, TARGETS[0], {"0": incarnation})):
                boundary.append("first replacement placement lost before second fault")
            for name in SHARD_COUNTERS:
                samples = (first_end["metrics"], readmitted["metrics_start"],
                           readmitted["metrics"], second_start["metrics_start"],
                           second_start["metrics"])
                if len({sample[name] for sample in samples}) != 1:
                    boundary.append(f"{name} changed across readmission boundary")
            sources = [(key, pg, first_end) for key, pg in reports[0]["writes"].items()]
            boundary.extend(f"readmitted {issue}" for issue in
                            recovery_blockers(readmitted, TARGETS[0], sources, {"0": incarnation}))
            count = first_end["metrics"]["request_start_total"]
            if (any(readmitted[point]["request_start_total"] != count for point in SAMPLES)
                    or second_start["metrics_start"]["request_start_total"] != count + 2):
                boundary.append("unexpected S3 traffic across readmission boundary")
            for key, pg in reports[0]["writes"].items():
                for stage, sample in (("readmitted", readmitted), ("cycle-2-before", second_start)):
                    if (segment_identity(sample, key, pg) != segment_identity(first_end, key, pg)
                            or not spare.placed(first_end, sample["shards"].get(key, []), key, pg,
                                                sample["routes"].get(str(pg)))):
                        boundary.append(f"{key} changed at {stage}")
        except (ValueError, KeyError, TypeError, IndexError) as error:
            boundary.append(f"readmission boundary evidence incomplete: {error}")
    else:
        boundary.append("readmission or cycle boundary evidence incomplete")
    try:
        boundary.extend(placement_epoch_blockers(timeline))
    except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
        boundary.append(f"placement timeline evidence incomplete: {error}")
    try:
        authority_issues = authority_blockers(timeline)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
        authority_issues = [f"authority timeline evidence incomplete: {error}"]
    try:
        log_blockers = log_history_blockers(all_snapshots)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
        log_blockers = {"evidence": [f"replica timeline evidence incomplete: {error}"]}
    final_snapshot = loaded.get(2, ({}, []))[0].get("after_writes", {})
    final_ok = (processes == final_snapshot.get("participants")
                and all(processes.get(name, {}).get("alive") for name in spare.ROLES if name != "storage1")
                and not processes.get("storage1", {}).get("alive", True))
    safety = run.get("check", {}).get("verdict", {}).get("result")
    passed = (status == 0 and run.get("recorder_passed") and run.get("replay_matches")
              and safety == "legal"
              and not correspondence and not boundary and not authority_issues and not log_blockers
              and all(report["passed"] for report in reports) and final_ok)
    return dict(format="s3-storage-spare-cycles-result-v1", passed=passed,
                recorder_exit_code=status, recorder_passed=run.get("recorder_passed"),
                safety=safety, cycles=reports,
                readmission=readmission.get("classification") if readmission else "unconfirmed",
                boundary_blockers=boundary, authority_blockers=authority_issues,
                attempt_correspondence_blockers=correspondence,
                cross_cycle_log_blockers=log_blockers, participants=processes,
                participants_ok=final_ok)


def main(path, phase, *args):
    if phase == "result":
        root = path
        status = int(args[0])
        processes = participants(args[1:], spare.ROLES)
        try:
            report = evaluate(root, status, processes)
        except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
            report = dict(format="s3-storage-spare-cycles-result-v1", passed=False,
                          recorder_exit_code=status, participants=processes,
                          evidence_error=str(error))
        for cycle in report.get("cycles", []):
            (root / f"cycle-{cycle['cycle']}" / "result.json").write_text(json.dumps(cycle, indent=2) + "\n")
        target = root / "history-spare-cycles" / "result.json"
        target.write_text(json.dumps(report, indent=2) + "\n")
        print(f"{target}: passed={report['passed']}")
        return 0 if report["passed"] else 1
    directory = path
    endpoint, binary, stop_status, _, *pids = args
    scenario = load(directory, "scenario")
    if phase == "quiet_end":
        report = observe_replacement(directory, binary, endpoint, scenario, stop_status, pids)
    else:
        report = spare.snapshot(directory.parent, binary, endpoint, scenario["trial"], stop_status, pids)
    with (directory / f"{phase}.json").open("x") as output:
        json.dump(report, output, indent=2, default=bytes.hex)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), sys.argv[2], *sys.argv[3:]))
