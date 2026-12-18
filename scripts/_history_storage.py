# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only observations and final verdict for the local storage-return trial."""

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from contextlib import closing

ROLES = ("frontend", "authority", "storage0", "storage1", "storage2")
PHASES = ("before", "down", "outage", "returned", "quiet_end", "after_reads", "after_writes")
SHARD_COUNTERS = ("shard_repair_shards_rewritten_total", "shard_backfill_shards_written_total")
SHARD_QUEUES = ("shard_repair_queue_depth", "shard_backfill_queue_depth")
SHARD_TABLES = ("placed_segment_shard_repairs", "placed_segment_shard_backfills")
SAMPLES = ("metrics_start", "metrics")
METRICS = ("request_start_total", "inflight_requests", "object_payload_reclaim_queue_depth",
           *SHARD_QUEUES, *SHARD_COUNTERS)
WORK = {
    "metadata_command_pending_slot": "cluster_epoch, pg_id, log_index, command_checksum",
    "placed_segment_shard_repairs": "data_pg_id, segment_okh, segment_vid, shard_index, attempt_count, last_error",
    "placed_segment_shard_backfills": "data_pg_id, segment_okh, segment_vid, desired_cluster_epoch, last_error",
    "shard_scavenger_observations": "shard_key, reason, last_error",
    "object_segments_reclaims": "bucket, key, generation_id",
    "object_payload_reclaim_claims": "bucket, key, generation_id, last_error",
    "object_generation_reservations": "bucket, key, generation_id",
    "bucket_write_reservations": "bucket_name, reservation_id",
}


def participants(pids, roles=ROLES):
    result = {}
    for name, pid in zip(roles, pids, strict=True):
        status = subprocess.run(["ps", "-o", "ppid=,state=", "-p", pid],
                                capture_output=True, text=True).stdout.split()
        alive = len(status) == 2 and status[0] == str(os.getppid()) and status[1] in ("R", "S", "D")
        result[name] = {"pid": int(pid), "alive": alive}
    return result


def acting(pg):
    return [0, 2 if pg == 0 else 1]


def database(pg_dir):
    uri = (pg_dir / "metadata.db").resolve().as_uri() + "?mode=ro"
    return closing(sqlite3.connect(uri, uri=True))


def read_db(pg_dir, bucket):
    # Include committed WAL frames even when a process has been terminated.
    with database(pg_dir) as db:
        db.execute("BEGIN")
        work = {}
        for table, columns in WORK.items():
            where = " WHERE resolved_at IS NULL" if table == "shard_scavenger_observations" else ""
            rows = db.execute(f"SELECT {columns} FROM {table}{where}").fetchall()
            if rows:
                work[table] = rows
        applied = db.execute("SELECT cluster_epoch, applied_log_index, applied_log_hash, state_digest "
                             "FROM metadata_command_replica_state").fetchone()
        segments = db.execute("SELECT key, segment_okh, segment_vid, data_pg_id, placement_cluster_epoch, "
                              "ec_k, ec_m FROM object_segments WHERE bucket=?", (bucket,)).fetchall()
        return {"work": work, "applied": applied, "segments": sorted(segments)}


def disk_snapshot(root, trial):
    # Read the actual committed segment identities from both metadata replicas.
    # A stopped disk is observable here even though it cannot serve requests.
    stores = {}
    shards = {}
    for pg in range(8):
        for node in acting(pg):
            pg_dir = root / f"storage-node-{node:04}/pg-{pg:04}"
            state = read_db(pg_dir, trial["bucket"])
            stores[f"{pg}/{node}"] = state
            if node != 0:
                continue
            for key, okh, vid, data_pg, epoch, k, m in state["segments"]:
                shards.setdefault(key, []).extend(shard_evidence(root, pg, okh, vid, data_pg, epoch, k, m))
    disk = (root / "storage-node-0002/pg-0000/metadata.db").stat()
    return stores, shards, [disk.st_dev, disk.st_ino]


def _crc64_entry(value):
    # Reflected CRC-64/NVME polynomial, as in crates/checksum/src/crc64.rs.
    for _ in range(8):
        value = (value >> 1) ^ (0x9A6C9329AC4BC9B5 if value & 1 else 0)
    return value


_CRC64_TABLE = tuple(map(_crc64_entry, range(256)))


def crc64_nvme(payload):
    mask = (1 << 64) - 1
    crc = mask
    for byte in payload:
        crc = (crc >> 8) ^ _CRC64_TABLE[(crc ^ byte) & 255]
    return crc ^ mask


def shard_evidence(root, pg, okh, vid, data_pg, epoch, k, m, owners=None):
    # Match storage::ShardKey::new, including the signed SQLite representation.
    prefix = okh + (vid % 2**64).to_bytes(8, "big")
    for owner in (acting(data_pg) if owners is None else owners):
        data = root / f"storage-node-{owner:04}/pg-{data_pg:04}"
        with database(data) as db:
            for index in range(k + m):
                shard = prefix + bytes([index])
                row = db.execute("SELECT status, data_size, crc64_nvme FROM shards "
                                 "WHERE shard_key=?", (shard,)).fetchone()
                path = data / "shards" / shard.hex()[:2] / shard.hex()
                if not row and not path.exists():
                    continue
                digest = size = checksum = None
                if path.is_file():
                    payload = path.read_bytes()
                    digest = hashlib.sha256(payload).hexdigest()
                    checksum = crc64_nvme(payload)
                    size = len(payload)
                yield dict(
                    metadata_pg=pg, data_pg=data_pg, epoch=epoch, ec=[k, m],
                    node=owner, index=index, shard=shard.hex(), row=row,
                    size=size, sha256=digest, crc64_nvme=checksum)


def sample_metrics(endpoint):
    metrics = subprocess.check_output(["curl", "-kfsS", "--max-time", "5",
                                       endpoint + "/__argmin/debug/metrics"], text=True)
    counters = {}
    for line in metrics.splitlines():
        name, _, value = line.partition(" ")
        if name in METRICS or name.startswith("shard_backfill_candidate_"):
            counters[name] = int(value)
    return counters


def control_snapshot(binary, socket):
    diagnostic = subprocess.run([binary, "control-plane-runtime-map-diagnostics", socket],
                                capture_output=True, text=True, timeout=5)
    diagnostics = diagnostic.stdout if diagnostic.returncode == 0 else diagnostic.stderr
    routes = {}
    for pg in range(8):
        nodes = acting(pg)
        check = subprocess.run([binary, "control-plane-pg-runtime-map-ready", socket, str(pg),
                                *map(str, nodes)], text=True, capture_output=True, timeout=5)
        routes[str(pg)] = ({"acting_set": nodes, "epochs": list(map(int, check.stdout.split()))}
                           if check.returncode == 0 else {"error": check.stderr})
    return diagnostics.split("control_plane_rpc ")[0], routes


def snapshot(directory, endpoint, binary, socket, *args):
    start = time.monotonic_ns()
    processes = participants(args[:-1])
    trial = load(directory, "scenario")["trial"]
    # A worker can retire its durable claim before we reach its database.
    # Sample again after the scan to catch completion during the final snapshot.
    opening = sample_metrics(endpoint)
    diagnostics, routes = control_snapshot(binary, socket)
    stores, shards, disk = disk_snapshot(directory.parent, trial)
    counters = sample_metrics(endpoint)
    return dict(start_ns=start, end_ns=time.monotonic_ns(), participants=processes,
                stop_status=int(args[-1]), disk=disk,
                metrics_start=opening, metrics=counters, diagnostics=diagnostics,
                routes=routes, stores=stores, shards=shards)


def load(directory, name):
    return json.loads((directory / (name + ".json")).read_text())


def observe_return(directory, binary, socket):
    # A new incarnation of a primary must clear its predecessor's lease
    # fence. Sample serving counts without probing S3 or driving peering.
    before = load(directory, "before")
    prior = before["routes"]["0"].get("epochs", [0])[0]
    budget = load(directory, "scenario")["budget"]
    returned = load(directory, "returned")
    start = returned["end_ns"]
    deadline = returned["start_ns"] + budget["return_deadline_ms"] * 1_000_000
    samples = []
    while True:
        status = subprocess.run([binary, "control-plane-runtime-map-ready", socket],
                                capture_output=True, text=True, timeout=5)
        now = time.monotonic_ns()
        elapsed = (now - start) / 1e6
        if status.returncode == 0:
            epoch, total, active = map(int, status.stdout.split())
            samples.append(dict(ms=elapsed, epoch=epoch, total=total, serving=active))
            if epoch > prior and total == active == 8 and elapsed >= budget["return_ms"]:
                # Allow the frontend its ordinary 100 ms refresh cycle.
                time.sleep(0.25)
                break
        else:
            samples.append(dict(ms=elapsed, error=status.stderr.strip()))
        # Reserve time for the full closing snapshot, even on failure.
        if now + 750_000_000 >= deadline:
            break
        time.sleep(0.25)
    return samples


def incarnation(snapshot):
    for line in snapshot["diagnostics"].splitlines():
        if line.startswith("node_id=2 "):
            return int(line.split()[1].removeprefix("incarnation="))
    return None


def serving(snapshot):
    if not snapshot["diagnostics"].startswith("epoch="):
        return False
    epoch = int(snapshot["diagnostics"].split()[0].removeprefix("epoch="))
    for pg in range(8):
        route = snapshot["routes"][str(pg)]
        if route.get("acting_set") != acting(pg) or len(route["epochs"]) != 2 or route["epochs"][0] != epoch:
            return False
    return incarnation(snapshot) is not None


def placed(snapshot, key, data_pg):
    # Ack rows for both shards are registered at the data PG primary.
    # Files, independently, must occupy distinct acting nodes.
    items = snapshot["shards"].get(key, [])
    files = [item for item in items if item["sha256"]]
    if sorted(item["node"] for item in files) != acting(data_pg):
        return False
    # EC 1+1 produces identical data and parity shard bytes.
    if len({item["sha256"] for item in files}) != 1:
        return False
    if sorted(item["index"] for item in files) != [0, 1]:
        return False
    for item in files:
        if (item["metadata_pg"], item["data_pg"], item["ec"]) != (data_pg + 1, data_pg, [1, 1]):
            return False
        if not any(ack["shard"] == item["shard"] and ack["row"]
                   and ack["row"][:2] == [0, item["size"]] for ack in items):
            return False
    return True


def blockers(snapshot):
    issues = []
    if not serving(snapshot):
        issues.append("serving map unavailable or unexpected")
    for pg in range(8):
        first = snapshot["stores"][f"{pg}/0"]
        second = snapshot["stores"][f"{pg}/{acting(pg)[1]}"]
        if not first["applied"] or first != second:
            issues.append(f"PG {pg} replica state missing or divergent")
        if first["work"] or second["work"]:
            issues.append(f"PG {pg} outstanding work")
    for name in METRICS:
        if name.endswith("_depth") and any(snapshot[sample].get(name) != 0 for sample in SAMPLES):
            issues.append(name)
    return issues


def continuity_checks(snapshots, trial):
    # Peering can temporarily interrupt serving or leave one replica behind.
    # It cannot erase evidence already observed on an intact disk.
    issues = {phase: [] for phase in PHASES}
    first_seen = {"before": {trial["affected"]: 0, trial["control"]: 2,
                              **{key: pg for key, pg in trial.get("retained", [])}},
                  "after_writes": {trial["affected_after"]: 0, trial["control_after"]: 2}}
    if trial["mode"] == "traffic":
        first_seen["outage"] = {trial["independent_write"]: 2}
    originals = {}
    for phase in PHASES:
        snapshot = snapshots[phase]
        for key, pg in first_seen.get(phase, {}).items():
            originals[key] = (pg, snapshot["shards"].get(key))
        for key, (pg, original) in originals.items():
            if not placed(snapshot, key, pg):
                issues[phase].append(f"{key} incomplete placement")
            elif snapshot["shards"][key] != original:
                issues[phase].append(f"{key} shard evidence changed")

    check_log_progress(snapshots, issues, acting)
    return issues


def check_log_progress(snapshots, issues, owners):
    last_position = {}
    fingerprints = {}
    for phase in issues:
        snapshot = snapshots[phase]
        if "stores" not in snapshot:
            issues[phase].append("missing applied log evidence for all replicas")
            continue
        for pg in range(8):
            for node in owners(pg):
                store = f"{pg}/{node}"
                applied = snapshot["stores"].get(store, {}).get("applied")
                if not applied or len(applied) != 4 or None in applied:
                    issues[phase].append(f"{store} missing applied log evidence")
                    continue
                epoch, index, log_hash, digest = applied
                position = (epoch, index)
                # Indexes can restart in a newer epoch. Within a PG every
                # observation of one position must identify the same state.
                previous = last_position.get(store)
                if previous is not None and position < previous:
                    issues[phase].append(f"{store} applied log regressed from {previous} to {position}")
                last_position[store] = position
                fingerprint = (log_hash, digest)
                if fingerprints.setdefault((pg, position), fingerprint) != fingerprint:
                    issues[phase].append(f"{store} conflicting log hash or state digest at {position}")


def phase_attempts(run, events, opening, closing, expected):
    cuts = run["phase_barriers"]
    start = cuts[opening]["released_ns"]
    end = cuts[closing]["drained_ns"]
    attempts = run["observations"]["attempts"]
    window = [a for a in attempts if a["end_ns"] > start and a["start_ns"] < end]
    calls = {e["id"]: (e["key"], e["request"]["method"]) for e in events if e["event"] == "invoke"}
    valid = (start <= end and all(start <= a["start_ns"] <= a["end_ns"] <= end for a in window)
             and [calls.get(a["id"]) for a in window] == expected)
    return valid, [a["id"] for a in window]


def process_checks(snapshots, processes):
    before, down, outage, returned, closed, reads, writes = [snapshots[p] for p in PHASES]
    victim = before["participants"]["storage2"]
    replacement = returned["participants"]["storage2"]
    independent = ROLES[:-1]
    participants_ok = all(
        sample[name]["alive"] and sample[name] == before["participants"][name]
        for sample in [processes] + [s["participants"] for s in snapshots.values()]
        for name in independent
    ) and all(s["participants"]["storage2"] == replacement for s in (closed, reads, writes))
    stopped = victim["alive"] and all(
        s["stop_status"] == 143 and s["participants"]["storage2"] == dict(victim, alive=False)
        for s in (down, outage))
    restarted = (replacement["pid"] != victim["pid"] and replacement["alive"]
                 and all(s["disk"] == before["disk"] for s in snapshots.values()))
    return stopped, restarted, participants_ok and processes["storage2"] == replacement


def maintenance_writes(start, end):
    return {name: end[name] - start[name] for name in SHARD_COUNTERS}


def new_shard_work(previous, current):
    # Compare only repair and backfill obligations. Foreground writes also
    # advance the replica logs and can create unrelated cleanup work.
    pending = []
    for name in SHARD_QUEUES:
        if any(current[sample][name] > previous["metrics"][name] for sample in SAMPLES):
            pending.append(name)
    for store, state in current["stores"].items():
        for table in SHARD_TABLES:
            prior = previous["stores"][store]["work"].get(table, [])
            if any(row not in prior for row in state["work"].get(table, [])):
                pending.append(f"{store} {table}")
    return pending


def request_checks(snapshots, trial, run, events):
    before = snapshots["before"]
    outage_calls = []
    validation_calls = [(trial[key], method) for key in ("affected", "control")
                        for method in ("GET", "HEAD")]
    if trial["mode"] == "traffic":
        outage_calls = [(trial["affected"], "GET"), (trial["control"], "GET"),
                        (trial["independent_write"], "PUT"), (trial["independent_write"], "GET")]
        validation_calls.append((trial["independent_write"], "GET"))
    for key, _ in trial.get("retained", []):
        validation_calls.extend(((key, "GET"), (key, "HEAD")))
    valid, attempts = phase_attempts(run, events, "prepared", "outage", outage_calls)
    validated, read_attempts = phase_attempts(run, events, "outage", "validated", validation_calls)
    base = before["metrics"]["request_start_total"]
    traffic = len(outage_calls)
    through_reads = traffic + len(validation_calls)
    counts = {"before": 0, "down": 0, "outage": traffic, "returned": traffic,
              "quiet_end": traffic, "after_reads": through_reads, "after_writes": through_reads + 4}
    unexpected = [
        phase for phase, snapshot in snapshots.items()
        if any(snapshot[sample].get("inflight_requests") != 0
               or snapshot[sample].get("request_start_total") != base + counts[phase]
               for sample in SAMPLES)
    ]
    return valid, attempts, validated, read_attempts, unexpected


def maintenance_checks(snapshots, checks):
    closed, reads, writes = [snapshots[p] for p in ("quiet_end", "after_reads", "after_writes")]
    snapshot_changes = {}
    for phase in snapshots:
        sample = snapshots[phase]
        delta = maintenance_writes(sample["metrics_start"], sample["metrics"])
        if any(delta.values()):
            snapshot_changes[phase] = delta
            checks[phase].append("maintenance counters changed during snapshot")
    progress = maintenance_writes(closed["metrics"], reads["metrics"])
    # Reads can queue asynchronous work that finishes only after writes resume.
    # The aggregate counters cannot establish that a later repair was unrelated.
    delayed = maintenance_writes(reads["metrics"], writes["metrics"])
    pending = new_shard_work(reads, writes)
    late_work = any(delayed.values()) or bool(pending) or "after_writes" in snapshot_changes
    read_change = (any(progress.values())
                   or "after_reads" in snapshot_changes
                   or any(closed["metrics"][k] != reads[sample][k]
                          for sample in SAMPLES for k in METRICS if k.endswith("_depth"))
                   or closed["stores"] != reads["stores"] or closed["shards"] != reads["shards"])
    if read_change:
        checks["after_reads"].append("unexplained recovery activity during validation")
    if late_work:
        checks["after_writes"].append("unexplained maintenance activity after validation")
    return snapshot_changes, progress, delayed, pending, late_work, read_change


def evaluate(snapshots, scenario, run, events, processes, status):
    trial = scenario["trial"]
    before, down, outage, returned, closed, reads, writes = [snapshots[p] for p in PHASES]
    stopped, restarted, final_ok = process_checks(snapshots, processes)
    valid, attempts, validated, read_attempts, unexpected = request_checks(snapshots, trial, run, events)
    traffic = trial["mode"] == "traffic"
    budget = scenario["budget"]
    outage_ms = (outage["start_ns"] - down["end_ns"]) / 1e6
    return_ms = (closed["start_ns"] - returned["end_ns"]) / 1e6
    continuity = continuity_checks(snapshots, trial)
    checks = {phase: blockers(snapshots[phase]) + continuity[phase] for phase in PHASES}
    snapshot_changes, progress, delayed, pending, late_work, read_change = maintenance_checks(snapshots, checks)
    if serving(closed) != serving(reads):
        checks["after_reads"].append("serving state changed during validation")
        read_change = True
    stable_outage = all(s["routes"] == before["routes"] and
                        incarnation(s) == incarnation(before) for s in (down, outage))
    independent_write = not traffic or placed(outage, trial["independent_write"], 2)
    exercised = (stopped and restarted and stable_outage and valid
                 and all(phase in ("after_reads", "after_writes") for phase in unexpected)
                 and not checks["before"] and outage_ms >= budget["outage_ms"]
                 and return_ms >= budget["return_ms"]
                 and (returned["start_ns"] - before["start_ns"]) / 1e6 < budget["lease_ms"])
    old = incarnation(before)
    new = incarnation(closed)
    ack_nodes = {item["node"] for item in before["shards"].get(trial["affected"], []) if item["row"]}
    if not (old and new and new > old and serving(closed)
            and closed["routes"]["0"]["epochs"][0] > before["routes"]["0"]["epochs"][0]):
        checks["quiet_end"].append("new serving storage incarnation unconfirmed")
    if (closed["end_ns"] - returned["start_ns"]) / 1e6 > budget["return_deadline_ms"]:
        checks["quiet_end"].append("return observation exceeded deadline")
    if not validated:
        checks["after_reads"].append("validation requests did not match the trial")
    # Only serving and outstanding-work blockers may clear during peering.
    intact = not any(continuity[p] for p in ("down", "outage", "returned"))
    converged = (exercised and intact and not snapshot_changes
                 and not checks["quiet_end"] and not checks["after_reads"]
                 and "after_reads" not in unexpected and not late_work)
    passed = (converged and final_ok and status == 0 and run["recorder_passed"]
              and not unexpected and not checks["after_writes"])
    return dict(format="s3-storage-return-result-v1", passed=passed,
                fault="exercised" if exercised else "unexercised", stopped=stopped,
                same_disk_restart=restarted, stable_outage=stable_outage,
                outage_attempts=attempts, validation_attempts=read_attempts,
                expected_traffic=valid and validated and not unexpected,
                unexpected_traffic_phases=unexpected,
                independent_write_placed_during_outage=independent_write if traffic else None,
                outage_ms=outage_ms, return_ms=return_ms, incarnation=[old, new],
                initial_payload_primary=next(iter(ack_nodes)) if len(ack_nodes) == 1 else None,
                blockers=checks, converged_before_reads=converged,
                work_observed=[p for p in PHASES if any(store["work"] for store in snapshots[p]["stores"].values())],
                snapshot_maintenance_changes=snapshot_changes, validation_read_changes=progress,
                post_validation_changes=delayed, post_validation_pending=pending,
                read_assistance="unresolved" if read_change or late_work else "no change observed",
                participants=processes, participants_ok=final_ok, recorder_exit_code=status)


def result(directory, status, processes):
    try:
        return evaluate({p: load(directory, p) for p in PHASES}, load(directory, "scenario"),
                        load(directory, "run"), load(directory, "history")["events"], processes, status)
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        return dict(format="s3-storage-return-result-v1", passed=False, fault="unexercised",
                    participants=processes, recorder_exit_code=status, evidence_error=str(error))


def main(directory, phase, *args):
    if phase == "result":
        report = result(directory, int(args[0]), participants(args[1:]))
    else:
        if phase == "quiet_end":
            samples = observe_return(directory, args[1], args[2])
        report = snapshot(directory, *args)
        if phase == "quiet_end":
            report["serving_samples"] = samples
    with (directory / (phase + ".json")).open("x") as out:
        json.dump(report, out, indent=2, default=bytes.hex)
    if phase == "result":
        print(f"{directory} fault={report['fault']} passed={report['passed']} ({directory}/result.json)")
        return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), *sys.argv[2:]))
