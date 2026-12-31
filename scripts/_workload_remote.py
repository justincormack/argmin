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


class Replica:
    def __init__(self, stack, number, pg_count):
        import sqlite3

        directory = Path.cwd() / f"storage-{number}"
        paths = sorted(directory.glob("pg-*/metadata.db"))
        if paths != [directory / f"pg-{i:04}/metadata.db" for i in range(pg_count)]:
            raise ValueError("expected every PG on this storage node")
        self.paths = [(path, path.stat()) for path in paths]
        self.connections = [
            stack.enter_context(contextlib.closing(sqlite3.connect(
                path.as_uri() + "?mode=ro", uri=True, isolation_level=None, timeout=0.05)))
            for path in paths
        ]

    def check_owner(self, identity):
        pid = int(identity.split(":")[0])
        opened = set()
        for fd in Path(f"/proc/{pid}/fd").iterdir():
            with contextlib.suppress(FileNotFoundError):
                target = fd.readlink()
                if target.name == "metadata.db":
                    opened.add(target)
        if opened != {path for path, _ in self.paths}:
            raise ValueError("unexpected storage process databases")


def routes(number):
    root = Path.cwd()
    env = dict(os.environ, ARGMIN_CLUSTER_CONFIG_PATH=str(root / "cluster.toml"),
               ARGMIN_PROCESS_ID=f"frontend-{number}")
    diagnostics = subprocess.check_output(
        [root / "argmin-s3", "control-plane-runtime-map-diagnostics", root / "unused.sock"],
        env=env, text=True, timeout=15, stdin=subprocess.DEVNULL)
    rows = []
    for line in diagnostics.splitlines():
        if line.startswith("pg_id="):
            row = dict(field.split("=", 1) for field in line.split())
            if row["state"] != "Active" or row["serving"] != "true":
                raise ValueError("inactive publication route")
            rows.append(dict(pg=int(row["pg_id"]), epoch=int(row["epoch"]), primary=int(row["primary"]),
                             actors=list(map(int, row["acting_set"].split(",")))))
    if not rows:
        raise ValueError("missing PG diagnostics, build server with test-publication-audit")
    return dict(epoch=int(diagnostics.split()[0].split("=")[1]), routes=sorted(rows, key=lambda r: r["pg"]))


class Recovery:
    """Independent SQLite connections while the reader keeps polling."""

    def __init__(self, stack, msg):
        from _workload_metrics import Frontend
        import _workload_recovery as recovery

        number = msg["number"]
        self.probe = Replica(stack, number, msg["pg_count"])
        self.endpoint = msg["endpoint"]
        identity = roles(number)["frontend"]["identity"]
        pid = int(identity.split(":")[0])

        def current():
            fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
            return f"{pid}:{fields[19]}"

        path = Path.cwd() / "obs" / f"fe-{number}.sock"
        self.frontend = Frontend(path, identity, current)
        self.seconds = msg["recovery_timeout"]
        self.tail_seconds = msg["tail_seconds"]
        self.exit = None
        self.opening = self.frontend.snapshot(self.probe)
        if not recovery.idle(self.opening):
            raise ValueError("recovery preflight requires idle databases and frontend gauges")
        self.wait = {}
        self.reads = {}
        self.window = {}

    def recover(self, window, received):
        import _workload_recovery as recovery
        if window is None:
            # An incomplete launch cannot pass. Keep the reader active for
            # a full tail and take a diagnostic sample on reachable hosts.
            at = received + self.tail_seconds * 10**9
            window = dict(tail_ns=at, deadline_ns=at)
        self.window_bounds = window
        self.received = received
        remaining = window["tail_ns"] - time.monotonic_ns()
        if remaining > 0:
            time.sleep(remaining / 10**9)
        # Send each numbered attempt separately on the existing SSH pipe.
        self.wait = recovery.wait_for_idle(self.probe, None, self.seconds, window["tail_ns"],
                                           frontend=self.frontend, stream=sys.stdout,
                                           deadline_ns=window["deadline_ns"])
        return time.monotonic_ns()

    def observe(self, directory, env, report, waits):
        import _workload_rejections as rejections
        self.window.update(waits=waits, before_ns=time.monotonic_ns())
        if report:
            try:
                indexes = sorted(rejections.expected_states(report))
                if indexes:
                    self.reads = rejections.observe(directory / "s3-workload", directory / "manifest.json",
                                                    report["config"]["mutation_run"], indexes, env=env)
            except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
                self.reads = dict(error="observation_failed")
        self.window["after_ns"] = time.monotonic_ns()
        return self.window["after_ns"]

    def confirm(self, reads):
        self.window["reads"] = reads
        self.wait["confirmation"] = self.frontend.snapshot(self.probe)


def start_history(directory, msg, recovery):
    from _workload_log import LogReader

    number = msg["number"]
    ready = threading.Event()
    stop = threading.Event()
    path = directory / "history.jsonl"
    errors = []
    preflight = {}
    exited = None
    common = msg.get("common_deadline", False)

    def record():
        try:
            with contextlib.ExitStack() as stack:
                reader = LogReader()
                reader.reclaim_members = msg.get("reclaim_members")
                reader.probe = Replica(stack, number, msg["pg_count"])
                reader.out = stack.enter_context(path.open("x"))
                reader.open_log(stack, directory / "workload-publications")

                def boundary(name):
                    before = time.monotonic_ns()
                    routing = routes(number) if name == "start" else None
                    heads = reader.scan(name)
                    if name == "end":
                        routing = routes(number)
                    identities = {k: v["identity"] for k, v in roles(number).items()}
                    reader.probe.check_owner(identities["storage"])
                    row = dict(boundary=name, format_version=2, runs=msg["runs"], roles=identities,
                               routing=routing, heads=heads, before_ns=before, after_ns=time.monotonic_ns(),
                               exited_ns=exited, watermark_count=reader.watermark_count)
                    if recovery:
                        row.update(format_version=6 if common else 4, endpoint=recovery.endpoint)
                        if common:
                            row.pop("exited_ns")
                            if name == "end":
                                row["window"] = recovery.window_bounds
                        if name == "start":
                            row.update(recovery=recovery.opening, recovery_timeout=recovery.seconds)
                    if name == "start":
                        if msg.get("sample_cpu"):
                            row["decoder_pid"] = reader.decoder.pid
                        preflight.update(row)
                    print(json.dumps(row), file=reader.out)

                boundary("start")
                ready.set()
                while not stop.wait(0.002):
                    reader.scan()
                    if reader.out.tell() > 64 * 1024**2:
                        raise ValueError("replica history too large")
                boundary("end")
        except Exception as exc:
            errors.append(str(exc))
        finally:
            ready.set()

    thread = threading.Thread(target=record, daemon=True)
    thread.start()
    ready.wait()
    if errors:
        raise ValueError(errors[0])

    def tail():
        nonlocal exited
        # The coordinator has finished waiting for every client call.
        exited = time.monotonic_ns()
        deadline = exited + msg["tail_seconds"] * 10**9
        time.sleep(msg["tail_seconds"])
        return deadline

    def finish():
        if not common and exited is None:
            tail()
        # The final scan can fail after the verification GETs have completed.
        # Keep their evidence outside the reader's stream and never fabricate
        # a closing watermark when only a prefix of the log is available.
        result = dict(number=number, errors=errors)
        if recovery:
            result["observations"] = dict(runs=msg["runs"], endpoint=recovery.endpoint,
                                          exited_ns=exited, recorded_ns=time.monotonic_ns(),
                                          recovery=recovery.wait, read_window=recovery.window,
                                          rejection_reads=recovery.reads)
            if common:
                obs = result["observations"]
                obs.pop("exited_ns")
                obs.update(window=recovery.window_bounds, received_ns=recovery.received, exit=recovery.exit)
        stop.set()
        thread.join()
        rows = []
        try:
            with path.open("rb") as history:
                for line in history:
                    if history.tell() > 64 * 1024**2:
                        raise ValueError("replica history too large")
                    rows.append(json.loads(line))
        except (OSError, ValueError) as exc:
            errors.append(str(exc))
        result["rows"] = rows or [preflight]
        return result

    return preflight, tail, finish


def decoder_ticks(pid):
    if pid is None:
        return None
    # The decoder normally exits during finalization, before host sampling
    # stops. Never substitute zero for a missing in-window observation.
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return int(fields[11]) + int(fields[12])
    except FileNotFoundError:
        return None


class CostProbe:
    """Use the same role counters in every arm, including idle controls."""

    def __init__(self, msg):
        import tomllib
        from _workload_metrics import Frontend

        self.mode = msg["metrics_cost"]
        self.identities = {role: data["identity"] for role, data in msg["roles"].items()}
        self.groups = {}
        for role, identity in self.identities.items():
            pid = identity.split(":")[0]
            group = Path(f"/proc/{pid}/cgroup").read_text().strip().split("::")[-1].lstrip("/")
            self.groups[role] = Path("/sys/fs/cgroup") / group / "cpu.stat"
        number = msg["number"]
        config = tomllib.loads(Path("cluster.toml").read_text())
        process = next(p for p in config["processes"] if p["id"] == f"frontend-{number}")
        path = Path.cwd() / "obs" / f"fe-{number}.sock"
        self.frontend = None
        if self.mode == "disabled":
            if "diagnostics_socket_path" in process or os.path.lexists(path):
                raise ValueError("expected disabled metrics")
        else:
            if process.get("diagnostics_socket_path") != str(path):
                raise ValueError("wrong metrics listener")
            self.frontend = Frontend(path, self.identities["frontend"], lambda: self.identity("frontend"))

    def identity(self, role):
        pid = self.identities[role].split(":")[0]
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return f"{pid}:{fields[19]}"

    def sample(self):
        cpu = {}
        for role, path in self.groups.items():
            cpu[role] = int(dict(line.split() for line in path.read_text().splitlines())["usage_usec"])
        identities = {role: self.identity(role) for role in cpu}
        if identities != self.identities:
            raise ValueError("role restarted")
        result = dict(mode=self.mode, roles=identities, cpu_us=cpu)
        if self.frontend:
            self.frontend.check()
            result["source"] = self.frontend.source
            if self.mode == "scrape":
                result["gauges"], result["scrape"] = self.frontend.observe()
        return result


def observe(number, pg_count, stop, samples, decoder_pid, cost=None):
    """Sample every replica independently on a dedicated static deployment."""
    directory = Path.cwd() / f"storage-{number}"
    device = directory.stat().st_dev
    disk = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}/stat")
    with contextlib.ExitStack() as stack:
        replica = Replica(stack, number, pg_count)
        while not stop.is_set():
            begin = time.monotonic_ns()
            wall = time.time_ns() // 1000
            roots = []
            for (path, original), db in zip(replica.paths, replica.connections):
                if not os.path.samestat(original, path.stat()):
                    raise ValueError("metadata database replaced")
                roots.append(db.execute("SELECT count(*) FROM object_segments_reclaims").fetchone()[0])
            cpu = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
            network = [line.split(":", 1)[1].split() for line in
                       Path("/proc/net/dev").read_text().splitlines()[2:]
                       if line.split(":")[0].strip() != "lo"]
            sample = dict(unix_us=wall, mono_us=begin//1000, roots=roots, cpu=cpu,
                          observer_cpu_ns=time.process_time_ns(), decoder_ticks=decoder_ticks(decoder_pid),
                          disk=list(map(int, disk.read_text().split())),
                          free_bytes=os.statvfs(directory).f_bavail * os.statvfs(directory).f_frsize,
                          rx_bytes=sum(int(row[0]) for row in network),
                          tx_bytes=sum(int(row[8]) for row in network))
            if cost:
                sample["metrics_cost"] = cost.sample()
            elapsed = time.monotonic_ns() - begin
            sample["duration_us"] = elapsed//1000 + 1
            samples.append(sample)
            stop.wait(max(0, 1 - elapsed/1e9))


def start_observer(number, pg_count, decoder_pid, cost=None):
    stop = threading.Event()
    samples = []

    def run():
        try:
            observe(number, pg_count, stop, samples, decoder_pid, cost)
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


def receive_binary(source, binary, spec):
    remaining = spec["size"]
    with binary.open("xb") as out:
        while remaining:
            chunk = source.read(min(remaining, 1024 * 1024))
            if not chunk:
                raise EOFError("truncated binary")
            out.write(chunk)
            remaining -= len(chunk)
    with binary.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != spec["sha256"]:
            raise ValueError("binary digest mismatch")
    binary.chmod(0o700)


def serve(directory, stack):
    root = Path.cwd()
    source = sys.stdin.buffer
    init = json.loads(source.readline())
    if hashlib.sha256(Path("cluster.toml").read_bytes()).hexdigest() != init["cluster_sha256"]:
        raise ValueError("wrong cluster manifest")
    binary = directory / "s3-workload"
    receive_binary(source, binary, init)
    if "decoder" in init:
        receive_binary(source, directory / "workload-publications", init["decoder"])
    if init.get("modules"):
        for module, code in init["modules"].items():
            if not re.fullmatch("_workload[a-z_]*", module):
                raise ValueError("invalid workload helper")
            (directory / (module + ".py")).write_text(code)
        sys.path.insert(0, str(directory))
    env = dict(os.environ, ARGMIN_WORKLOAD_ACCESS_KEY="argmin-multihost-primary",
               ARGMIN_WORKLOAD_SECRET_KEY=Path("material/s3-secret-access-key").read_text().strip())
    disk = subprocess.check_output(["findmnt", "-n", "-o", "SOURCE,FSTYPE", "-T", root], text=True)
    machine = hashlib.sha256(Path("/etc/machine-id").read_bytes()).hexdigest()
    reply(dict(host=platform.node(), kernel=platform.release(), cpus=os.cpu_count(),
               machine=machine,
               disk=disk.strip(), arch=platform.machine(), ticks_per_second=os.sysconf("SC_CLK_TCK")))
    report = None
    recovery = None
    opening = {}
    for line in source:
        msg = json.loads(line)
        op = msg["command"]
        if op == "monotonic":
            reply(dict(remote_ns=time.monotonic_ns(), machine=machine,
                       boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip()))
            continue
        if op == "history":
            recovery = Recovery(stack, msg) if msg.get("recovery_timeout") else None
            opening, tail, finish_history = start_history(directory, msg, recovery)
            reply(opening)
            continue
        if op == "recover":
            received = time.monotonic_ns()
            reply(dict(phase=op, after_ns=recovery.recover(msg["window"], received)))
            continue
        if op == "verify_reads":
            reply(dict(phase=op, after_ns=recovery.observe(directory, env, report, msg["waits"])))
            continue
        if op == "finish_history":
            if recovery:
                recovery.confirm(msg["reads"])
            reply(dict(machine=machine, cluster_sha256=init["cluster_sha256"],
                       decoder_sha256=init["decoder"]["sha256"], **finish_history()))
            continue
        if op == "traces":
            reply(traces(msg["number"], msg["windows"]))
            continue
        if op == "observe":
            cost = CostProbe(msg) if msg.get("metrics_cost") else None
            finish = start_observer(msg["number"], msg["pg_count"], opening.get("decoder_pid"), cost)
            reply(cost.frontend.source if cost and cost.frontend else None)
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
        if op == "run" and recovery:
            with subprocess.Popen(args, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as child:
                try:
                    output, _ = child.communicate(timeout=msg["timeout"])
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                    output = None
                exited = time.monotonic_ns()
                recovery.exit = dict(phase="exit", machine=machine, client=msg["client"],
                                     run=msg["schedule"]["mutation_run"], exited_ns=exited, status=child.returncode)
                reply(recovery.exit)
        else:
            child = subprocess.run(args, env=env, timeout=msg["timeout"], stdin=subprocess.DEVNULL,
                                   stdout=subprocess.PIPE)
            output = child.stdout
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        try:
            report = json.loads(output) if output else None
        except ValueError:
            if not recovery:
                raise
            report = None
        reply(dict(status=child.returncode, report=report,
                   client_cpu_s=after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=Path.cwd(), prefix="workload-") as tmp, contextlib.ExitStack() as stack:
        serve(Path(tmp), stack)
