# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Observe automatic placement replacement without driving peering or S3."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

from _history_storage import (METRICS, SAMPLES, check_log_progress, load, maintenance_checks,
                              maintenance_writes, participants, phase_attempts, read_db,
                              request_checks, sample_metrics, shard_evidence)

VOTERS = ("101", "102", "103")
ROLES = ("frontend", *VOTERS, "storage0", "storage1", "storage2", "storage3")
PHASES = ("before", "down", "outage", "quiet_end", "after_reads", "after_writes")
LIVE = [1, 2, 3]
# The certified starting topology is deterministic. Primary choice is dynamic.
INITIAL = [[0, 1, 2], [0, 1, 3], [0, 1, 2], LIVE, [0, 2, 3], [0, 2, 3], LIVE, LIVE]


def fields(line):
    return dict(token.split("=", 1) for token in line.split() if "=" in token)


def observe(root, binary):
    def query(command, voter, env=None):
        socket = root / "sockets" / f"control-plane-{voter}.sock"
        try:
            result = subprocess.run([binary, command, socket], capture_output=True, text=True,
                                    env=env, timeout=5)
        except subprocess.TimeoutExpired:
            return f"{command} timed out on {voter}"
        return result.stdout if not result.returncode else result.stderr

    local = os.environ.copy()
    local.pop("ARGMIN_CONTROL_PLANE_CLIENT_SOCKET_PATHS", None)
    voters = {v: fields(query("control-plane-authority-clock-status", v, local)) for v in VOTERS}
    raw = query("control-plane-runtime-map-diagnostics", "101").split("control_plane_rpc ")[0]
    routes = {}
    nodes = {}
    for line in raw.splitlines():
        row = fields(line)
        if line.startswith("pg_id="):
            row["acting_set"] = list(map(int, row["acting_set"].split(",")))
            routes[row["pg_id"]] = row
        if line.startswith("node_id="):
            nodes[row["node_id"]] = row
    return dict(at_ns=time.monotonic_ns(), voters=voters, routes=routes, nodes=nodes,
                diagnostic=raw if not routes else None)


def snapshot(root, binary, endpoint, trial, stop_status, pids):
    start = time.monotonic_ns()
    processes = participants(pids, ROLES)
    opening = sample_metrics(endpoint)
    sample = observe(root, binary)
    stores, shards = disks(root, trial)
    closing = sample_metrics(endpoint)
    return dict(start_ns=start, end_ns=time.monotonic_ns(), participants=processes,
                stop_status=int(stop_status), metrics_start=opening, metrics=closing,
                stores=stores, shards=shards, **sample)


def observe_replacement(directory, binary, endpoint, scenario, stop_status, pids):
    budget = scenario["budget"]
    before, down, outage = [load(directory, phase) for phase in ("before", "down", "outage")]
    deadline = down["start_ns"] + budget["deadline_ms"] * 1_000_000
    trial = scenario["trial"]
    following = []
    since = previous = None
    with (directory / "transitions.jsonl").open("x") as log:
        while True:
            # Reserve time for a final snapshot even when routes never activate.
            final = time.monotonic_ns() + 1_000_000_000 >= deadline
            if final or (since and time.monotonic_ns() - since >= budget["settle_ms"] * 1_000_000):
                sample = snapshot(directory.parent, binary, endpoint, trial, stop_status, pids)
                issues = replica_blockers(sample, True) + recovery_blockers(sample, True)
                originals = original_shards(trial, before, down, outage, [*following, sample])
                for key, (pg, original) in originals.items():
                    valid = placed(original, sample["shards"].get(key, []), key, pg,
                                   sample["routes"].get(str(pg)))
                    if not valid:
                        issues.append(f"{key} missing or changed shard on expected placement")
                if any(maintenance_writes(sample["metrics_start"], sample["metrics"]).values()):
                    issues.append("maintenance counters changed during snapshot")
                # Keep the very snapshot that satisfied the closing conditions.
                if (final or sample["end_ns"] >= deadline
                        or (not issues and sample["routes"] == previous)):
                    return sample
                sample["blockers"] = issues
                # A later clean snapshot cannot erase a durable log regression.
                # Retain all replicas, including those still catching up.
                sample["stores"] = {name: {"applied": state["applied"]}
                                    for name, state in sample["stores"].items()}
                del sample["shards"]
            else:
                sample = observe(directory.parent, binary)
            now = sample["at_ns"]
            if not serving(sample, True):
                since = None
            elif since is None or previous != sample["routes"]:
                since = now
            previous = sample["routes"]
            following.append(sample)
            print(json.dumps(sample), file=log, flush=True)
            time.sleep(0.5)


def disks(root, trial):
    stores = {f"{pg}/{node}": read_db(root / f"storage-node-{node:04}/pg-{pg:04}", trial["bucket"])
              for pg in range(8) for node in range(4)}
    shards = {}
    for key, *segment in stores["3/1"]["segments"]:
        shards.setdefault(key, []).extend(shard_evidence(root, 3, *segment, owners=range(4)))
    return stores, shards


def authority(sample):
    voters = sample["voters"]
    leaders = [v for v in VOTERS if voters[v].get("local_raft_authority_leader") == "true"]
    if len(leaders) != 1:
        return None
    leader = leaders[0]
    clock = voters[leader]
    term = clock.get("current_raft_term")
    generation = clock.get("generation")
    if not (term and term.isdecimal() and generation and generation.isdecimal()
            and clock.get("established") == "true" and clock.get("bound_raft_term") == term
            and clock.get("blocked_reason") == "None"):
        return None
    for voter in VOTERS:
        expected = "true" if voter == leader else "false"
        if (voters[voter].get("current_raft_term") != term
                or voters[voter].get("local_raft_authority_leader") != expected
                or voters[voter].get("local_raft_authority_serving") != expected):
            return None
    return dict(leader=leader, term=term, clock_generation=generation)


def serving(sample, replaced):
    routes = sample["routes"]
    if set(routes) != set(map(str, range(8))) or set(sample["nodes"]) != {"0", "1", "2", "3"}:
        return False
    if len({r["epoch"] for r in routes.values()}) != 1:
        return False
    for pg, r in routes.items():
        owners = LIVE if replaced else INITIAL[int(pg)]
        if (r["state"] != "Active" or r["serving"] != "true"
                or sorted(r["acting_set"]) != owners or int(r["primary"]) not in owners):
            return False
    return all((node["lease_deadline_ms"] == "-") == (replaced and name == "0")
               for name, node in sample["nodes"].items())


def placed(original, items, key, pg, current):
    # With three candidates and three shards the placer uses canonical node
    # order. Backfill can retain old files and acknowledgement rows alongside
    # new ones. Check each live location against the original shard identity.
    route = original["routes"].get(str(pg))
    if not route or not current:
        return False
    expected = [x for x in original["shards"].get(key, []) if x["sha256"]]
    expected.sort(key=lambda x: x["index"])
    if ([x["node"] for x in expected] != sorted(route["acting_set"])
            or [x["index"] for x in expected] != [0, 1, 2]):
        return False
    owners = sorted(current["acting_set"])
    if len(owners) != 3:
        return False
    for index, src in enumerate(expected):
        files = [x for x in items if x["index"] == index and x["node"] == owners[index]
                 and x["sha256"]]
        if len(files) != 1:
            return False
        item = files[0]
        if (item["ec"] != [2, 1] or item["metadata_pg"] != 3 or item["data_pg"] != pg
                or item["epoch"] != int(route["epoch"])
                or any(item[field] != src[field] for field in ("shard", "sha256", "size"))):
            return False
        # The data PG primary holds acknowledgements separately from the files.
        original_ack = [x["row"] for x in original["shards"][key]
                        if x["node"] == int(route["primary"]) and x["shard"] == src["shard"]]
        if len(original_ack) != 1 or not original_ack[0]:
            return False
        status, size, checksum = original_ack[0]
        # The SQLite acknowledgement encodes the unsigned CRC as a signed i64.
        # Compare the bytes even when this is the very first observation.
        if (status != 0 or size != item["size"] or checksum is None
                or item.get("crc64_nvme") != checksum % (1 << 64)
                or src.get("crc64_nvme") != item["crc64_nvme"]):
            return False
        if not any(x["node"] == int(current["primary"]) and x["shard"] == src["shard"]
                   and list(x["row"] or ()) == list(original_ack[0]) for x in items):
            return False
    return True


def authority_epoch(sample):
    epochs = {int(route["epoch"]) for route in sample["routes"].values()}
    if len(epochs) == 1:
        return epochs.pop()
    # Peering may prevent the authority from returning a serving map while
    # still identifying the cluster epoch in its diagnostic.
    match = re.search(r"\bin cluster epoch (\d+)\b", sample.get("diagnostic") or "")
    return int(match[1]) if match else None


def outage_write_route(key, before, down, outage, following):
    rows = outage["shards"].get(key, [])
    owners = {item["node"] for item in rows if item["row"]}
    epochs = {item["epoch"] for item in rows}
    # The recorded shard evidence comes from the committed segment on PG 3.
    recorded = [segment[4] for segment in outage["stores"]["3/1"]["segments"]
                if segment[0] == key and segment[3] == 7]
    if len(owners) != 1 or not owners.issubset(LIVE) or len(recorded) != 1 or epochs != set(recorded):
        return None
    epoch = recorded[0]
    # The recorder cannot start the PUT until down is complete, and drains
    # it before outage. Bound it even if a map at the write epoch is missing.
    prior = (before, down)
    later = (outage, *following)
    lower = max((e for s in prior if (e := authority_epoch(s)) is not None), default=None)
    upper = min((e for s in later if (e := authority_epoch(s)) is not None), default=None)
    if lower is None or upper is None or not lower <= epoch <= upper:
        return None
    # PG 7 never changes membership. Use the durable ack owner only when
    # the write epoch falls inside a gap in the observed PG 7 routes.
    owner = owners.pop()
    observed = None
    for sample in (*prior, *later):
        route = sample["routes"].get("7")
        if route and int(route["epoch"]) == epoch:
            if sorted(route["acting_set"]) != LIVE or int(route["primary"]) != owner:
                return None
            observed = route
    return observed or dict(primary=owner, epoch=epoch, acting_set=LIVE)


def original_shards(trial, before, down, outage, following):
    originals = {trial["affected"]: (0, before), trial["control"]: (7, before)}
    if trial["mode"] == "traffic":
        key = trial["independent_write"]
        route = outage_write_route(key, before, down, outage, following)
        originals[key] = (7, dict(routes={"7": route}, shards=outage["shards"]))
    return originals


def check_shards(snapshots, trial, checks, samples):
    before, down, outage, closed, reads, writes = [snapshots[p] for p in PHASES]
    keys = original_shards(trial, before, down, outage, [*samples, closed, reads, writes])
    results = {}
    for phase in PHASES:
        sample = snapshots[phase]
        if phase == "after_writes":
            keys.update({trial["affected_after"]: (0, sample), trial["control_after"]: (7, sample)})
        for key, (pg, original) in keys.items():
            if phase in ("before", "down") and key == trial["independent_write"]:
                continue
            # During lease expiry, check the original files and acknowledgements
            # even if the control plane cannot currently serve a runtime map.
            placement = original if phase in ("down", "outage") else sample
            route = placement["routes"].get(str(pg))
            results[phase, key] = placed(original, sample["shards"].get(key, []), key, pg, route)
            if phase == "outage" and key == trial["independent_write"] and not route:
                checks[phase].append(f"{key} outage PUT epoch or acknowledgement owner unconfirmed")
            elif not results[phase, key]:
                checks[phase].append(f"{key} missing or changed shard on expected placement")
    return results


def process_checks(snapshots, processes):
    before, down, outage, closed, reads, writes = [snapshots[p] for p in PHASES]
    victim = before["participants"]["storage0"]
    stopped = victim["alive"] and all(
        s["stop_status"] == 143 and s["participants"]["storage0"] == dict(victim, alive=False)
        for s in (down, outage, closed, reads, writes))
    survivors = all(
        group[name]["alive"] and group[name] == before["participants"][name]
        for group in [processes] + [s["participants"] for s in snapshots.values()]
        for name in ROLES if name != "storage0"
    ) and processes["storage0"] == dict(victim, alive=False)
    return stopped, survivors


def replica_blockers(sample, replaced):
    issues = []
    for pg in range(8):
        states = [sample["stores"][f"{pg}/{node}"] for node in (LIVE if replaced else INITIAL[pg])]
        if not states[0]["applied"] or any(
                s["applied"] != states[0]["applied"] or s["segments"] != states[0]["segments"]
                for s in states):
            issues.append(f"PG {pg} replicas disagree or lack applied state")
    return issues


def recovery_blockers(sample, replaced):
    issues = []
    if not serving(sample, replaced):
        issues.append("expected serving placement unavailable")
    for store, state in sample["stores"].items():
        if state["work"]:
            issues.append(f"{store} outstanding work")
    for name in METRICS:
        if name.endswith("_depth") and any(sample[k].get(name) != 0 for k in SAMPLES):
            issues.append(name)
    return issues


def check_replica_history(snapshots, samples, checks):
    # Insert the full closing attempts in observation order. A route-only poll
    # has no disk observations. A retry without applied evidence fails closed.
    history = {}
    for phase in PHASES:
        if phase == "quiet_end":
            for index, sample in enumerate(samples, 1):
                if "start_ns" in sample or "stores" in sample or "blockers" in sample:
                    history[f"transition {index}"] = sample
        history[phase] = snapshots[phase]
    issues = {name: [] for name in history}
    check_log_progress(history, issues, lambda pg: range(4))
    for name, problems in issues.items():
        if name in checks:
            checks[name].extend(problems)
        else:
            checks["quiet_end"].extend(f"{name} {problem}" for problem in problems)


def blockers(snapshots, trial, samples):
    # Peering and pending work are expected while the lease expires. Preserve
    # them separately from the continuity checks required at every phase.
    checks = {p: [] for p in PHASES}
    check_replica_history(snapshots, samples, checks)
    placements = check_shards(snapshots, trial, checks, samples)
    transient = {}
    for phase in PHASES:
        replaced = phase in ("quiet_end", "after_reads", "after_writes")
        checks[phase].extend(replica_blockers(snapshots[phase], replaced))
        issues = recovery_blockers(snapshots[phase], replaced)
        if phase in ("down", "outage"):
            transient[phase] = issues
        else:
            checks[phase].extend(issues)
    return checks, placements, transient


def evaluate(snapshots, scenario, run, events, processes, status, samples):
    trial, budget = scenario["trial"], scenario["budget"]
    before, down, outage, closed, reads, writes = [snapshots[p] for p in PHASES]
    stopped, survivors = process_checks(snapshots, processes)
    checks, placements, transient = blockers(snapshots, trial, samples)
    valid, attempts, validated, read_attempts, unexpected = request_checks(snapshots, trial, run, events)
    observed = [before, down, outage, *samples, closed, reads, writes]
    original = authority(before)
    stable = bool(original) and all(authority(s) == original for s in observed)
    changes, progress, delayed, pending, late, read_change = maintenance_checks(snapshots, checks)
    exercised = (stopped and stable and not run["interventions"] and valid and not checks["before"]
                 and not set(unexpected).intersection(PHASES[:4]))
    start = down["start_ns"]
    duration = (closed["end_ns"] - start) / 1e6
    active = None
    for sample in reversed(samples):
        if not serving(sample, True) or sample["routes"] != closed["routes"]:
            break
        active = sample["at_ns"]
    ordered = all(a["at_ns"] < b["at_ns"] for a, b in zip(observed, observed[1:]))
    activated_before_reads = bool(
        active and ordered and serving(closed, True) and serving(before, False)
        and closed["at_ns"] - active >= budget["settle_ms"] * 1_000_000
        and int(closed["routes"]["0"]["epoch"]) > int(before["routes"]["0"]["epoch"]))
    if not activated_before_reads:
        checks["quiet_end"].append("spare activation unconfirmed")
    if duration > budget["deadline_ms"]:
        checks["quiet_end"].append("replacement deadline exceeded")
    if any(s["routes"] != closed["routes"] for s in (reads, writes)):
        checks["after_reads"].append("placement changed after validation began")
        read_change = True
    if not validated:
        checks["after_reads"].append("validation requests did not match the trial")
    write_calls = [(trial[key], method) for key in ("affected_after", "control_after")
                   for method in ("PUT", "GET")]
    written, write_attempts = phase_attempts(run, events, "validated", "written", write_calls)
    if not written:
        checks["after_writes"].append("post-replacement requests did not match the trial")
    converged = (exercised and not changes and not unexpected and not late and
                 not any(checks[p] for p in ("down", "outage", "quiet_end", "after_reads")))
    passed = (converged and survivors and status == 0 and run["recorder_passed"]
              and not checks["after_writes"])
    return dict(format="s3-storage-spare-result-v1", passed=passed,
                fault="exercised" if exercised else "unexercised", stopped=stopped,
                authority=original, stable_authority=stable, interventions=run["interventions"],
                participants=processes, participants_ok=survivors, recorder_exit_code=status,
                outage_attempts=attempts, validation_attempts=read_attempts, write_attempts=write_attempts,
                unexpected_traffic_phases=unexpected, blockers=checks, transient_observations=transient,
                activated_before_reads=activated_before_reads, observation_ms=duration,
                activation_ms=(active - start) / 1e6 if active else None,
                initial_payload_primary=before["routes"].get("0", {}).get("primary"),
                independent_write_placed_during_outage=placements.get(("outage", trial["independent_write"])),
                expected_traffic=valid and validated and written and not unexpected,
                safety=run["check"]["verdict"]["result"], availability=run["observations"]["coverage"]["met"],
                historical_payload_placed=serving(closed, True) and placements["quiet_end", trial["affected"]],
                converged_before_reads=converged, snapshot_maintenance_changes=changes,
                validation_read_changes=progress, post_validation_changes=delayed,
                post_validation_pending=pending,
                read_assistance="unresolved" if read_change or late else "no change observed")


def result(directory, status, processes):
    try:
        samples = [json.loads(line) for line in (directory / "transitions.jsonl").read_text().splitlines()]
        return evaluate({p: load(directory, p) for p in PHASES}, load(directory, "scenario"),
                        load(directory, "run"), load(directory, "history")["events"], processes, status, samples)
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        return dict(format="s3-storage-spare-result-v1", passed=False, fault="unexercised",
                    participants=processes, recorder_exit_code=status, evidence_error=str(error))


def main(directory, phase, endpoint, binary, stop_status, status, *pids):
    scenario = load(directory, "scenario")
    if phase == "result":
        report = result(directory, int(status), participants(pids, ROLES))
    elif phase == "quiet_end":
        report = observe_replacement(directory, binary, endpoint, scenario, stop_status, pids)
    else:
        report = snapshot(directory.parent, binary, endpoint, scenario["trial"], stop_status, pids)
    with (directory / (phase + ".json")).open("x") as out:
        json.dump(report, out, indent=2, default=bytes.hex)
    if phase == "result":
        print(f"{directory} fault={report['fault']} passed={report['passed']} ({directory}/result.json)")
        return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), *sys.argv[2:]))
