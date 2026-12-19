# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Observe automatic placement replacement without driving peering or S3."""

import json
from pathlib import Path
import re
import sys
import time

import _history_leadership as leadership
from _history_authority import INITIAL, LIVE, VOTERS, authority, clock_refusal, observe, serving
from _history_storage import (METRICS, SAMPLES, check_log_progress, load, maintenance_checks,
                              maintenance_writes, participants, phase_attempts, read_db,
                              request_checks, sample_metrics, shard_evidence)

ROLES = ("frontend", *VOTERS, "storage0", "storage1", "storage2", "storage3")
PHASES = ("before", "down", "outage", "quiet_end", "after_reads", "after_writes")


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


def assess_readmission(before, stopped, previous, observations, final):
    """Classify the returned node separately from the replacement verdict."""
    def decimal(value):
        return isinstance(value, str) and value.isdecimal()

    old = before["nodes"].get("0", {})
    current = final["nodes"].get("0", {})
    old_incarnation = old.get("incarnation")
    new_incarnation = current.get("incarnation")
    new_process = final["participants"]["storage0"]
    participants_stable = all(
        final["participants"][name] == previous["participants"][name]
        and final["participants"][name]["alive"]
        for name in ROLES if name != "storage0")
    authority_before = authority(previous)
    stable = bool(authority_before) and all(
        authority(sample) == authority_before and not clock_refusal(sample)
        for sample in [before, *stopped, *observations])
    clock_error = leadership.leadership_error([before, *stopped, *observations])
    expected_pgs = {str(pg) for pg in range(8)}
    expected_nodes = {str(node) for node in range(4)}
    old_process = before["participants"]["storage0"]

    def stopped_record_consistent(sample):
        node = sample.get("nodes", {}).get("0")
        if node is None:
            return set(sample.get("routes", {})) != expected_pgs
        return node.get("incarnation") == old_incarnation

    def stopped_process_consistent(sample):
        if "participants" not in sample:
            return "start_ns" not in sample
        return (sample.get("stop_status") == 143
                and sample["participants"].get("storage0") == dict(old_process, alive=False))

    stopped_consistent = (decimal(old_incarnation) and old_process["alive"]
                          and previous.get("nodes", {}).get("0", {}).get("incarnation") == old_incarnation
                          and previous.get("nodes", {}).get("0", {}).get("lease_deadline_ms") == "-"
                          and all(stopped_record_consistent(sample)
                                  and stopped_process_consistent(sample)
                                  for sample in stopped))
    incarnation_sequence = [old_incarnation] + [
        sample["nodes"]["0"].get("incarnation") for sample in observations
        if sample["nodes"].get("0")]
    incarnation_monotonic = (all(decimal(value) for value in incarnation_sequence)
                             and all(int(left) <= int(right)
                                     for left, right in zip(incarnation_sequence,
                                                            incarnation_sequence[1:])))
    incarnation_advanced = (incarnation_monotonic and decimal(new_incarnation)
                            and int(new_incarnation) > int(old_incarnation))
    deadline = current.get("lease_deadline_ms", "")
    leader_clock = final["voters"].get(authority_before["leader"], {}) if authority_before else {}
    committed = leader_clock.get("committed_timestamp_high_water_ms", "")
    leased = (decimal(deadline) and decimal(committed)
              and int(deadline) > int(committed))
    unavailable_maps = sum(not sample["routes"] for sample in observations)

    def coherent_epoch(sample):
        routes = sample.get("routes", {})
        if set(routes) != expected_pgs or set(sample.get("nodes", {})) != expected_nodes:
            return None
        values = [route.get("epoch") for route in routes.values()]
        if not all(decimal(value) for value in values) or len(set(values)) != 1:
            return None
        for route in routes.values():
            acting = route.get("acting_set")
            primary = route.get("primary")
            if (not isinstance(acting, list) or len(acting) != 3
                    or any(type(node) is not int for node in acting)
                    or len(set(acting)) != 3 or not decimal(primary)
                    or int(primary) not in acting
                    or route.get("state") != "Active" or route.get("serving") != "true"):
                return None
        return int(values[0])

    epoch = coherent_epoch(previous)
    baseline_map_coherent = epoch is not None
    membership_unchanged = baseline_map_coherent and bool(final["routes"])
    for sample in observations:
        routes = sample["routes"]
        if not routes:
            continue
        observed_epoch = coherent_epoch(sample)
        if observed_epoch is None:
            membership_unchanged = False
            continue
        if epoch is None or observed_epoch < epoch:
            membership_unchanged = False
        epoch = observed_epoch
        if (baseline_map_coherent and any(
                sorted(route["acting_set"]) != sorted(previous["routes"][pg]["acting_set"])
                for pg, route in routes.items())):
            membership_unchanged = False
    unplaced = all(0 not in route.get("acting_set", ()) for sample in observations
                   for route in sample["routes"].values())
    no_s3_requests = all(
        sample["metrics"]["request_start_total"] == previous["metrics"]["request_start_total"]
        for sample in observations if "metrics" in sample)
    readmitted = (new_process["alive"] and
                  new_process["pid"] != before["participants"]["storage0"]["pid"] and
                  incarnation_advanced and stopped_consistent and leased and stable
                  and not clock_error and membership_unchanged and
                  unplaced and no_s3_requests and participants_stable)
    return dict(format="s3-storage-readmission-observation-v2",
                classification="readmitted_unplaced" if readmitted else "unconfirmed",
                elapsed_ms=(final["end_ns"] - observations[0]["start_ns"]) / 1e6,
                old_incarnation=old_incarnation, new_incarnation=new_incarnation,
                restarted_process=new_process, incarnation_advanced=incarnation_advanced,
                stopped_incarnation_consistent=stopped_consistent,
                readmission_incarnation_monotonic=incarnation_monotonic,
                lease_restored=leased, lease_deadline_ms=deadline,
                authority_committed_timestamp_ms=committed,
                authority_stable=stable, leadership_error=clock_error,
                participants_stable=participants_stable,
                pre_restart_map_coherent=baseline_map_coherent,
                placement_membership_unchanged=membership_unchanged,
                unavailable_map_polls=unavailable_maps, unplaced=unplaced,
                no_foreground_s3=no_s3_requests,
                observations=[dict(start_ns=sample["start_ns"], end_ns=sample.get("end_ns"),
                                   at_ns=sample["at_ns"], voters=sample["voters"],
                                   nodes=sample["nodes"], routes=sample["routes"],
                                   runtime_map_error=sample.get("runtime_map_error"),
                                   diagnostic=sample.get("diagnostic"),
                                   metrics={"request_start_total":
                                            sample["metrics"]["request_start_total"]},
                                   participants=sample.get("participants"))
                              for sample in observations])


def observe_readmission(directory, binary, endpoint, scenario, stop_status, pids):
    """Return the original disk after the S3 verdict, without issuing S3 requests."""
    before = load(directory, "before")
    transitions = [json.loads(line) for line in (directory / "transitions.jsonl").read_text().splitlines()]
    stopped = [load(directory, phase) for phase in PHASES[1:3]]
    stopped.extend(transitions)
    stopped.extend(load(directory, phase) for phase in PHASES[3:])
    previous = stopped[-1]
    trial = scenario["trial"]
    deadline = time.monotonic_ns() + 20_000_000_000
    observations = []
    while True:
        start = time.monotonic_ns()
        sample = dict(start_ns=start, metrics=sample_metrics(endpoint),
                      **observe(directory.parent, binary))
        observations.append(sample)
        node = sample["nodes"].get("0", {})
        if node.get("lease_deadline_ms", "-") != "-" or time.monotonic_ns() >= deadline:
            final = snapshot(directory.parent, binary, endpoint, trial, stop_status, pids)
            observations.append(final)
            report = assess_readmission(before, stopped, previous, observations, final)
            if report["classification"] == "readmitted_unplaced" or time.monotonic_ns() >= deadline:
                return report
        time.sleep(0.5)


def observe_replacement(directory, binary, endpoint, scenario, stop_status, pids):
    budget = scenario["budget"]
    before, down, outage = [load(directory, phase) for phase in ("before", "down", "outage")]
    deadline = down["start_ns"] + budget["deadline_ms"] * 1_000_000
    trial = scenario["trial"]
    following = []
    since = previous = None
    with (directory / "transitions.jsonl").open("x") as log:
        def record(sample):
            following.append(sample)
            print(json.dumps(sample, default=bytes.hex), file=log, flush=True)

        if trial["fault"] == "leadership":
            def collect(full):
                if full:
                    return snapshot(directory.parent, binary, endpoint, trial, stop_status, pids)
                return observe(directory.parent, binary)

            confirmed = leadership.transfer(directory, binary, before, down, budget, collect, record)
            if confirmed is None:
                return collect(True)
            deadline = confirmed + budget["deadline_ms"] * 1_000_000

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
            record(sample)
            time.sleep(0.5)


def disks(root, trial):
    stores = {f"{pg}/{node}": read_db(root / f"storage-node-{node:04}/pg-{pg:04}", trial["bucket"])
              for pg in range(8) for node in range(4)}
    shards = {}
    segments = {(key, *segment) for node in range(4)
                for key, *segment in stores[f"3/{node}"]["segments"]}
    for key, *segment in sorted(segments):
        shards.setdefault(key, []).extend(shard_evidence(root, 3, *segment, owners=range(4)))
    return stores, shards


def placed(original, items, key, pg, current, fresh_epoch_bounds=None):
    # With three candidates and three shards the placer uses canonical node
    # order. Backfill can retain old files and acknowledgement rows alongside
    # new ones. Check each live location against the original shard identity.
    route = original["routes"].get(str(pg))
    if not route or not current:
        return False
    source_owners = sorted(route["acting_set"])
    if len(source_owners) != 3:
        return False
    if "stores" in original:
        epochs = {row[4] for store in original["stores"].values()
                  for row in store["segments"] if row[0] == key and row[3] == pg}
        if len(epochs) != 1:
            return False
        segment_epoch = epochs.pop()
    else:
        # An outage write can carry a bounded synthetic route in lieu of a
        # complete serving map. Its shard record supplies the same epoch.
        segment_epoch = int(route["epoch"])
    if segment_epoch > int(route["epoch"]):
        return False
    if fresh_epoch_bounds is not None and not fresh_epoch_bounds[0] <= segment_epoch <= fresh_epoch_bounds[1]:
        return False
    expected = [x for x in original["shards"].get(key, [])
                if x["sha256"] and x["index"] in (0, 1, 2)
                and x["node"] == source_owners[x["index"]]]
    expected.sort(key=lambda x: x["index"])
    if ([x["node"] for x in expected] != source_owners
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
                or item["epoch"] != segment_epoch or src["epoch"] != segment_epoch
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
    setup_epoch = authority_epoch(before)
    read_epoch = authority_epoch(reads)
    write_epoch = authority_epoch(writes)
    setup_bounds = (setup_epoch, setup_epoch) if setup_epoch is not None else (1, 0)
    post_bounds = ((read_epoch, write_epoch)
                   if read_epoch is not None and write_epoch is not None else (1, 0))
    fresh_bounds = {trial["affected"]: setup_bounds,
                    trial["control"]: setup_bounds,
                    trial["affected_after"]: post_bounds,
                    trial["control_after"]: post_bounds}
    results = {}
    for sample in samples:
        if "stage" in sample and "stores" in sample:
            for key, (pg, source) in keys.items():
                if not placed(source, sample["shards"].get(key, []), key, pg,
                              source["routes"].get(str(pg))):
                    checks["quiet_end"].append(f"{sample['stage']} {key} original placement lost")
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
            results[phase, key] = placed(original, sample["shards"].get(key, []), key, pg, route,
                                         fresh_epoch_bounds=fresh_bounds.get(key))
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


def activation_times(samples, closed, settle_ms):
    """Track the first serving replacement even if its routes later disappear."""
    first = sustained = None
    for sample in [*samples, closed]:
        if not serving(sample, True):
            sustained = None
            continue
        if first is None:
            first = sample["at_ns"]
        if sample["routes"] != closed["routes"]:
            sustained = None
        elif sustained is None:
            sustained = sample["at_ns"]
    if sustained is not None and closed["at_ns"] - sustained < settle_ms * 1_000_000:
        sustained = None
    return first, sustained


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
    first, sustained = activation_times([down, outage, *samples], closed, budget["settle_ms"])
    ordered = all(a["at_ns"] < b["at_ns"] for a, b in zip(observed, observed[1:]))
    details = {}
    elapsed = duration
    if trial["fault"] == "leadership":
        report = leadership.assess(snapshots, samples, scenario, run, checks["quiet_end"], first)
        details["leadership"] = report
        elapsed = report["post_confirmation_observation_ms"]
        for sample in samples:
            if "start_ns" not in sample:
                continue
            if sample["participants"] != down["participants"] or sample["stop_status"] != 143:
                survivors = False
            if any(sample[m].get("inflight_requests") != 0 or
                   sample[m].get("request_start_total") != outage["metrics"]["request_start_total"]
                   for m in SAMPLES):
                unexpected.append(sample.get("stage", "transition"))
        exercised = (stopped and report["transfer_observed"] and ordered and valid and not unexpected
                     and not checks["before"])
    activated_before_reads = bool(
        sustained is not None and ordered and serving(before, False)
        and int(closed["routes"]["0"]["epoch"]) > int(before["routes"]["0"]["epoch"]))
    if not activated_before_reads:
        checks["quiet_end"].append("spare activation unconfirmed")
    if elapsed is not None and elapsed > budget["deadline_ms"]:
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
    return dict(format=f"s3-storage-{trial['fault']}-result-v1", passed=passed, **details,
                fault="exercised" if exercised else "unexercised", stopped=stopped,
                authority=original, stable_authority=stable, interventions=run["interventions"],
                participants=processes, participants_ok=survivors, recorder_exit_code=status,
                outage_attempts=attempts, validation_attempts=read_attempts, write_attempts=write_attempts,
                unexpected_traffic_phases=unexpected, blockers=checks, transient_observations=transient,
                activated_before_reads=activated_before_reads, observation_ms=duration,
                activation_ms=(first - start) / 1e6 if first is not None else None,
                sustained_activation_ms=(sustained - start) / 1e6 if sustained is not None else None,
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
    scenario = load(directory, "scenario")
    fault = scenario["trial"]["fault"]
    try:
        samples = [json.loads(line) for line in (directory / "transitions.jsonl").read_text().splitlines()]
        run = load(directory, "run")
        if fault == "leadership" and run["interventions"] != load(directory, "interventions"):
            raise ValueError("recorder intervention history differs from supervisor")
        return evaluate({p: load(directory, p) for p in PHASES}, scenario,
                        run, load(directory, "history")["events"], processes, status, samples)
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        return dict(format=f"s3-storage-{fault}-result-v1", passed=False, fault="unexercised",
                    participants=processes, recorder_exit_code=status, evidence_error=str(error))


def main(directory, phase, endpoint, binary, stop_status, status, *pids):
    scenario = load(directory, "scenario")
    if phase == "result":
        report = result(directory, int(status), participants(pids, ROLES))
    elif phase == "readmission":
        report = observe_readmission(directory, binary, endpoint, scenario, stop_status, pids)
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
