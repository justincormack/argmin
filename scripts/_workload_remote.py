# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Run over one private SSH pipe, inside a disposable multihost Raft deployment."""

from bisect import bisect_right
from collections import Counter
import contextlib
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import resource
import subprocess
import sys
import tempfile
import threading
import time


def reply(value):
    print(json.dumps(value), flush=True)


def roles(number):
    result = {}
    for role in ("frontend", "storage", "control"):
        unit = f"{Path.cwd().name}-{role}-{number}-1.service"
        pid = int(subprocess.check_output(["systemctl", "--user", "show", unit,
                                           "--value", "--property=MainPID"], text=True))
        root = Path(f"/proc/{pid}")
        fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
        io = dict(line.split(": ") for line in (root / "io").read_text().splitlines())
        group = (root / "cgroup").read_text().strip().split("::")[-1].lstrip("/")
        cpu = Path("/sys/fs/cgroup") / group / "cpu.stat"
        result[role] = dict(identity=f"{pid}:{fields[19]}", cpu_ticks=int(fields[11])+int(fields[12]),
                            read_bytes=int(io["read_bytes"]), write_bytes=int(io["write_bytes"]),
                            cpu_stat=dict(line.split() for line in cpu.read_text().splitlines())
                            if cpu.is_file() else None)
    return result


def observe(number, pg_count, stop, samples):
    """Sample every replica independently on a dedicated static deployment."""
    import sqlite3

    directory = Path.cwd() / f"storage-{number}"
    device = directory.stat().st_dev
    disk = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}/stat")
    paths = sorted(directory.glob("pg-*/metadata.db"))
    if paths != [directory / f"pg-{i:04}/metadata.db" for i in range(pg_count)]:
        raise ValueError("expected every PG on this storage node")
    with contextlib.ExitStack() as stack:
        databases = []
        for path in paths:
            db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True,
                                 isolation_level=None, timeout=0.05)
            stack.callback(db.close)
            databases.append((path, path.stat(), db))
        while not stop.is_set():
            begin = time.monotonic_ns()
            wall = time.time_ns() // 1000
            roots = []
            for path, original, db in databases:
                if not os.path.samestat(original, path.stat()):
                    raise ValueError("metadata database replaced")
                roots.append(db.execute("SELECT count(*) FROM object_segments_reclaims").fetchone()[0])
            cpu = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
            network = [line.split(":", 1)[1].split() for line in
                       Path("/proc/net/dev").read_text().splitlines()[2:]
                       if line.split(":")[0].strip() != "lo"]
            sample = dict(unix_us=wall, mono_us=begin//1000, roots=roots, cpu=cpu,
                          disk=list(map(int, disk.read_text().split())),
                          free_bytes=os.statvfs(directory).f_bavail * os.statvfs(directory).f_frsize,
                          rx_bytes=sum(int(row[0]) for row in network),
                          tx_bytes=sum(int(row[8]) for row in network))
            elapsed = time.monotonic_ns() - begin
            sample["duration_us"] = elapsed//1000 + 1
            samples.append(sample)
            stop.wait(max(0, 1 - elapsed/1e9))


def start_observer(number, pg_count):
    stop = threading.Event()
    samples = []

    def run():
        try:
            observe(number, pg_count, stop, samples)
        except Exception as exc:
            samples.append(dict(error=str(exc)))

    thread = threading.Thread(target=run, daemon=True)
    thread.start()

    def finish():
        stop.set()
        thread.join()
        return samples

    return finish


# Wire codes come from StorageRpcMessageKind. Never use trace text as
# an operation label or expose request IDs in workload artifacts.
LOCK_DETAIL = re.compile(
    rb" wait_us=(\d{1,20})(?: rpc_kind=(\d{1,5}) ahead=(\d{1,20}) initial_holder_kind=(\d{1,5})"
    rb" held=([01]) sleeps=(\d{1,20}))?\s*$"
)


def record_pg_lock(row, event, line):
    match = LOCK_DETAIL.search(line)
    if not match:
        return False
    wait = int(match[1])
    outcome = "wait" if event == b"metadata_command_session_wait" else "timeout"
    if outcome == "wait":
        row["session_wait_us"] += wait
        row["max_session_wait_us"] = max(row["max_session_wait_us"], wait)
    if match[2] is None:
        # Pre-instrumentation waits have only an aggregate duration.
        return outcome == "wait"
    rpc, ahead, holder, held, sleeps = map(int, match.groups()[1:])
    if (max(rpc, holder) > 65535 or (holder and not held)
            or (ahead == 0 and (held or sleeps or outcome == "wait"))):
        return False
    groups = row.setdefault("pg_lock", {}).setdefault(outcome, {})
    for field, kind in (("by_rpc", rpc), ("by_initial_holder", holder if held else "none")):
        stats = groups.setdefault(field, {}).setdefault(str(kind), Counter())
        stats["count"] += 1
        stats["wait_us"] += wait
        stats["max_wait_us"] = max(stats["max_wait_us"], wait)
        stats["max_ahead"] = max(stats["max_ahead"], ahead)
        stats["sleeps"] += sleeps
    return True


def trace_counts(lines, windows):
    # Parse only fixed event names and numeric fields. Keep paths, identifiers
    # and user data out of the collected output. A line can have two event keys.
    starts = [w["begin"] for w in windows]
    counts = [Counter() for _ in windows]
    invalid = set()
    header = re.compile(rb"trace ts_us=(\d+) trace_id=\S+ depth=\d+ event=(\w+) ")
    first = last = None
    events = {b"metadata_command_conflict", b"metadata_command_backoff",
              b"metadata_command_lock_wait_blocked", b"metadata_command_session_wait",
              b"metadata_command_session_timeout", b"storage_rpc_error", b"object_payload_reclaim_event"}
    for line in lines:
        match = header.match(line)
        if not match:
            continue
        timestamp = int(match[1])
        if first is None:
            first = timestamp
        last = timestamp
        event = match[2]
        if event not in events:
            continue
        i = bisect_right(starts, timestamp) - 1
        if i < 0 or timestamp >= windows[i]["end"]:
            continue
        row = counts[i]
        row[event.decode()] += 1
        if event in (b"metadata_command_session_wait", b"metadata_command_session_timeout"):
            if not record_pg_lock(row, event, line):
                invalid.add(i)
        elif event == b"object_payload_reclaim_event" and b" event=pg_capacity_deferred" in line:
            row["pg_capacity_deferred"] += 1
        elif event == b"storage_rpc_error" and b" error_code=MetadataCommandContention " in line:
            row["metadata_contention"] += 1
    # Sparse roles may have no event beyond the last request. Never report
    # a zero count for an interval outside the observed trace span.
    result = []
    for i, window in enumerate(windows):
        row = counts[i]
        if "pg_lock" in row:
            # A mix of legacy and attributed waits would silently understate
            # contention in the per-operation breakdown.
            waiters = row["pg_lock"].get("wait", {}).get("by_rpc", {})
            if sum(v["count"] for v in waiters.values()) != row["metadata_command_session_wait"]:
                invalid.add(i)
        covered = first is not None and first <= window["begin"] and window["end"] <= last
        result.append(dict(row) if covered and i not in invalid else None)
    return result


def traces(number, windows):
    result = {}
    for role in ("frontend", "storage"):
        with Path(f"logs/{role}-{number}.trace").open("rb") as lines:
            result[role] = trace_counts(lines, windows)
    return result


def serve(directory):
    root = Path.cwd()
    source = sys.stdin.buffer
    init = json.loads(source.readline())
    if hashlib.sha256(Path("cluster.toml").read_bytes()).hexdigest() != init["cluster_sha256"]:
        raise ValueError("wrong cluster manifest")
    binary = directory / "s3-workload"
    remaining = init["size"]
    with binary.open("xb") as out:
        while remaining:
            chunk = source.read(min(remaining, 1024 * 1024))
            if not chunk:
                raise EOFError("truncated client")
            out.write(chunk)
            remaining -= len(chunk)
    with binary.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != init["sha256"]:
            raise ValueError("client digest mismatch")
    binary.chmod(0o700)
    env = dict(os.environ, ARGMIN_WORKLOAD_ACCESS_KEY="argmin-multihost-primary",
               ARGMIN_WORKLOAD_SECRET_KEY=Path("material/s3-secret-access-key").read_text().strip())
    disk = subprocess.check_output(["findmnt", "-n", "-o", "SOURCE,FSTYPE", "-T", root], text=True)
    machine = hashlib.sha256(Path("/etc/machine-id").read_bytes()).hexdigest()
    reply(dict(host=platform.node(), kernel=platform.release(), cpus=os.cpu_count(),
               machine=machine,
               disk=disk.strip(), arch=platform.machine(), ticks_per_second=os.sysconf("SC_CLK_TCK")))
    for line in source:
        msg = json.loads(line)
        op = msg["command"]
        if op == "traces":
            reply(traces(msg["number"], msg["windows"]))
            continue
        if op == "observe":
            finish = start_observer(msg["number"], msg["pg_count"])
            reply(True)
            continue
        if op == "finish":
            reply(dict(machine=machine, cluster_sha256=init["cluster_sha256"],
                       start_unix_us=msg["start_unix_us"], samples=finish()))
            continue
        if op == "roles":
            reply(roles(msg["number"]))
            continue
        if op == "clock":
            reply(time.time_ns() // 1000)
            continue
        if op not in ("claim", "reset", "run", "cleanup"):
            raise ValueError("unknown command")
        manifest = directory / "manifest.json"
        manifest.write_text(json.dumps(msg["member"]))
        args = [binary, op, manifest]
        if op == "run":
            schedule = directory / "schedule.json"
            schedule.write_text(json.dumps(msg["schedule"]))
            args.append(schedule)
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        child = subprocess.run(args, env=env, timeout=msg["timeout"], stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        reply(dict(status=child.returncode, report=json.loads(child.stdout) if child.stdout else None,
                   client_cpu_s=after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=Path.cwd(), prefix="workload-") as tmp:
        serve(Path(tmp))
