# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Run over one private SSH pipe, inside a disposable multihost Raft deployment."""

import hashlib
import json
import os
from pathlib import Path
import platform
import resource
import subprocess
import sys
import tempfile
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
    reply(dict(host=platform.node(), kernel=platform.release(), cpus=os.cpu_count(),
               machine=hashlib.sha256(Path("/etc/machine-id").read_bytes()).hexdigest(),
               disk=disk.strip(), arch=platform.machine(), ticks_per_second=os.sysconf("SC_CLK_TCK")))
    for line in source:
        msg = json.loads(line)
        op = msg["command"]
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
