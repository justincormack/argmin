# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only interference evidence for a dedicated, static standalone server."""

import contextlib
from pathlib import Path
import sqlite3

from _workload import DEPTH

# METADATA_COMMAND_CHECKPOINT_MIN_LOG_DISTANCE in storage/cluster/core.rs.
# Only measure the distance trigger, not initial or frame-risk checkpoints.
DISTANCE = 64
QUERY = """
SELECT cluster_epoch, applied_log_index,
       (SELECT max(c.applied_log_index) FROM metadata_command_checkpoints c
        WHERE c.cluster_epoch = s.cluster_epoch AND c.pg_id = ?
          AND c.applied_log_index <= s.applied_log_index),
       (SELECT count(*) FROM object_segments_reclaims
        WHERE bucket = ? AND key >= ? AND key < ?)
FROM metadata_command_replica_state s WHERE singleton = 0
"""


class Probe:
    def __init__(self, stack, directory, pid, writer):
        root = directory.resolve()
        node = root / "node-0000"
        paths = sorted(node.glob("pg-*/metadata.db"))
        opened = set()
        for fd in Path(f"/proc/{pid}/fd").iterdir():
            with contextlib.suppress(FileNotFoundError):
                target = fd.readlink()
                if target.name == "metadata.db":
                    opened.add(target)
        if (list(root.glob("node-*")) != [node] or not paths or opened != set(paths)
                or paths != [node / f"pg-{i:04}/metadata.db" for i in range(len(paths))]):
            raise ValueError("expected all metadata databases of one standalone server")
        self.paths = [(p, p.stat()) for p in paths]
        self.connections = [
            stack.enter_context(contextlib.closing(sqlite3.connect(
                path.as_uri() + "?mode=ro", uri=True, timeout=0.01, isolation_level=None)))
            for path in paths
        ]
        prefix = writer["namespace"] + "/objects"
        self.bounds = writer["dataset"]["bucket"], prefix + "/", prefix + "0"

    def read(self):
        # Each statement releases its snapshot before we visit the next PG.
        pgs = []
        for pg, db in enumerate(self.connections):
            path, original = self.paths[pg]
            current = path.stat()
            if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
                raise ValueError(f"database replaced in PG {pg}")
            row = db.execute(QUERY, (pg, *self.bounds)).fetchone()
            if not row:
                raise ValueError(f"missing replica state in PG {pg}")
            epoch, applied, checkpoint, roots = row
            pgs.append({"epoch": epoch, "applied": applied, "checkpoint": checkpoint, "roots": roots})
        return pgs


def due(pg):
    return pg["checkpoint"] is not None and pg["applied"] - pg["checkpoint"] >= DISTANCE


def backlog(pgs):
    return {"roots": sum(pg["roots"] for pg in pgs),
            "due_pgs": sum(map(due, pgs))}


def quiet(sample):
    return (sample.get("pgs") and all(pg["checkpoint"] is not None for pg in sample["pgs"])
            and not any(backlog(sample["pgs"]).values())
            and sample["metrics"].get(DEPTH) == 0)


def evaluate(samples, foreground, writer, stopped_us, seconds):
    """Require a clean baseline, measured pressure, and two post-writer clears."""
    begin = max(r["timeline"]["start_unix_us"] for r in (foreground, writer))
    end = min(r["timeline"]["start_unix_us"] + r["elapsed_us"] for r in (foreground, writer))
    deadline = stopped_us + seconds * 1_000_000
    peak = {"roots": 0, "due_pgs": 0}
    progress = {"net_root_decreases": 0, "due_pgs_checkpointed": 0}
    issues = set()
    previous = None
    pending = set()
    residual = None
    cleared = None
    quiet_once = False
    tracking = False
    for s in samples:
        if s["mono_us"] + s["uncertainty_us"] > deadline:
            break
        after = s["mono_us"] - s["uncertainty_us"] >= stopped_us
        pgs = s.get("pgs")
        if s["issues"] or not pgs or any(pg["checkpoint"] is None for pg in pgs):
            issues.add("incomplete_debt_samples")
            previous = None
            quiet_once = False
            residual = None
            continue
        counts = backlog(pgs)
        overlap = (begin <= s["unix_us"] - s["uncertainty_us"]
                   and s["unix_us"] + s["uncertainty_us"] < end)
        if overlap:
            tracking = True
            for key in peak:
                peak[key] = max(peak[key], counts[key])
        if previous:
            for i, (old, pg) in enumerate(zip(previous, pgs, strict=True)):
                if (pg["epoch"] != old["epoch"] or pg["applied"] < old["applied"]
                        or (pg["checkpoint"] or 0) < (old["checkpoint"] or 0)):
                    issues.add("replica_discontinuity")
                if i in pending and (pg["checkpoint"] or 0) > old["checkpoint"]:
                    progress["due_pgs_checkpointed"] += 1
                    pending.remove(i)
                if overlap and due(pg):
                    pending.add(i)
                if tracking and previous_start >= begin:
                    progress["net_root_decreases"] += max(0, old["roots"] - pg["roots"])
        previous = pgs
        previous_start = s["unix_us"] - s["uncertainty_us"]
        if after:
            residual = counts
            if quiet(s):
                if quiet_once:
                    cleared = s["mono_us"] + s["uncertainty_us"] - stopped_us
                    break
                quiet_once = True
            else:
                quiet_once = False
    if not peak["roots"]:
        issues.add("no_reclaim_pressure")
    if not peak["due_pgs"]:
        issues.add("no_checkpoint_pressure")
    if peak["roots"] and not progress["net_root_decreases"]:
        issues.add("no_reclaim_progress")
    if peak["due_pgs"] and not progress["due_pgs_checkpointed"]:
        issues.add("no_checkpoint_progress")
    if cleared is None:
        issues.add("drain_unconfirmed")
    return {"peak_during_overlap": peak, "progress": progress, "remaining": residual,
            "writer_exit_observed_mono_us": stopped_us, "deadline_seconds": seconds,
            "confirmed_clear_us_after_exit": cleared, "issues": sorted(issues)}
