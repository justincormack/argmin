# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only interference evidence for a dedicated, static standalone server."""

import contextlib
from pathlib import Path
import sqlite3

from _workload import DEPTH, SCAN_COUNTERS

# METADATA_COMMAND_CHECKPOINT_MIN_LOG_DISTANCE in storage/cluster/core.rs.
# Only measure the distance trigger, not initial or frame-risk checkpoints.
DISTANCE = 64
QUERY = """
SELECT cluster_epoch, applied_log_index,
       (SELECT max(c.applied_log_index) FROM metadata_command_checkpoints c
        WHERE c.cluster_epoch = s.cluster_epoch AND c.pg_id = ?
          AND c.applied_log_index <= s.applied_log_index),
       roots, oldest_created_ms
FROM metadata_command_replica_state s
CROSS JOIN (SELECT count(*) AS roots, min(created_at) AS oldest_created_ms
            FROM object_segments_reclaims WHERE bucket = ? AND key >= ? AND key < ?)
WHERE singleton = 0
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
            epoch, applied, checkpoint, roots, oldest = row
            pgs.append({"epoch": epoch, "applied": applied, "checkpoint": checkpoint, "roots": roots,
                        "oldest_created_ms": oldest})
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


def safety_scan(samples, stopped_us, seconds, clear_us=None):
    """Bound a whole periodic pass after post-writer debt at zero depth."""
    deadline = stopped_us + (seconds * 1_000_000 if clear_us is None else clear_us)
    completed = "reclaim_worker_completed_total"
    required = SCAN_COUNTERS | {DEPTH, "reclaim_scan_in_pass", "reclaim_worker_active", completed}
    evidence = None
    residual = None
    baseline = None
    pending_clear = False
    previous = None
    for s in samples:
        if s["mono_us"] + s["uncertainty_us"] > deadline:
            break
        metrics = s["metrics"]
        pgs = s.get("pgs")
        if s["issues"] or not pgs or not required <= metrics.keys():
            return {"issue": "incomplete_scan_samples"}
        if metrics["reclaim_scan_scanner_started_total"] != 1:
            return {"issue": "discontinuous_scanner"}
        if previous and (len(pgs) != len(previous["pgs"]) or any(
                a["epoch"] != b["epoch"] or a["applied"] > b["applied"]
                for a, b in zip(previous["pgs"], pgs))):
            return {"issue": "replica_discontinuity"}
        prior, previous = previous, s
        if evidence is not None or s["mono_us"] - s["uncertainty_us"] < stopped_us:
            continue
        roots = backlog(pgs)["roots"]
        if residual is None:
            if roots and metrics[DEPTH] == 0:
                residual = {"roots_at_zero_depth": roots, "observed_mono_us": s["mono_us"]}
            continue
        # Align the idle HTTP baseline with the preceding SQLite reads.
        # Even this sample's own PG reads may already reflect the new pass.
        if baseline is None:
            before = prior["metrics"]
            if (not metrics["reclaim_scan_in_pass"] and not metrics["reclaim_worker_active"]
                    and not metrics[DEPTH] and not before[DEPTH]
                    and before[completed] == metrics[completed]):
                baseline = metrics
                residual.update(baseline_mono_us=s["mono_us"], baseline_roots=backlog(prior["pgs"])["roots"])
                pending_clear = not roots
            elif not roots:
                return {"issue": "unconfirmed_safety_scan"}
            continue
        delta = {k: metrics[k] - baseline[k] for k in sorted(SCAN_COUNTERS)}
        # A failed lookup still advances the PG cursor. Check the batch
        # counter and reject conflicting evidence from sparse payload events.
        if delta["reclaim_scan_inspection_error_total"] or any(
                metrics.get(k, 0) > baseline.get(k, 0)
                for k in ("reclaim_discovery_error", "reclaim_discovery_wrong_pg")):
            return {"issue": "safety_scan_inspection_error"}
        if not delta["reclaim_scan_safety_started_total"]:
            # SQLite may already see the effects of a scan that began after
            # this scrape. Only the next scrape is ordered after those reads.
            if pending_clear:
                return {"issue": "cleared_before_safety_scan"}
            pending_clear = not roots
        finished = delta["reclaim_scan_safety_finished_total"]
        if finished:
            passes = delta["reclaim_scan_pass_total"]
            if (finished > delta["reclaim_scan_safety_started_total"] or finished > passes
                    or delta["reclaim_scan_pg_total"] < passes * len(pgs)
                    or delta["reclaim_scan_batch_total"] < passes):
                return {"issue": "inconsistent_safety_scan"}
            evidence = {**residual, "finish_observed_mono_us": s["mono_us"],
                        "roots_at_finish_observation": roots, "delta": delta}
    if evidence is not None:
        if clear_us is not None:
            # A dedicated, quiescent writer leaves one cleanup per durable row.
            # Other activity or publication during recovery can break this
            # equality. Keep the observations and flag the unexplained difference.
            end = previous["metrics"]
            evidence["worker_completions_to_clear"] = end[completed] - baseline[completed]
            if (end["reclaim_worker_active"] or not quiet(previous)
                    or evidence["worker_completions_to_clear"] != evidence["baseline_roots"]):
                evidence["issue"] = "unreconciled_worker_completions"
        return evidence
    return {"issue": "no_zero_depth_residual" if residual is None else "unconfirmed_safety_scan"}
