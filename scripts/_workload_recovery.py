# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Publication recovery checks for one frontend and its local storage databases."""

import json
import sqlite3
import time

from _workload import HTTP_METHODS, RECOVERY_SAMPLE

GAUGES = ("metadata_command_recovery_flights_max", "inflight_requests",
          *(f"http_{method}_{g}" for method in HTTP_METHODS for g in ("active", "waiting")))
ROOTS = ("pending", "bucket_writes", "generations", "streams")
STATE = """
SELECT cluster_epoch, applied_log_index, applied_log_hash,
       EXISTS(SELECT 1 FROM metadata_command_pending_slot),
       EXISTS(SELECT 1 FROM bucket_write_reservations),
       EXISTS(SELECT 1 FROM object_generation_reservations),
       EXISTS(SELECT 1 FROM stream_uploads)
FROM metadata_command_replica_state WHERE singleton = 0
"""


def snapshot(probe, scrape):
    # Bracket the whole pass, including the runtime gauges, with SQLite
    # change counters. Each pair must come from the same connection.
    before = time.monotonic_ns()
    try:
        versions = [db.execute("PRAGMA data_version").fetchone()[0] for db in probe.connections]
        pgs = []
        for pg, db in enumerate(probe.connections):
            epoch, index, digest, *roots = db.execute(STATE).fetchone()
            pgs.append(dict(pg=pg, epoch=epoch, index=index, hash=digest % (1 << 64),
                            version=versions[pg], **dict(zip(ROOTS, roots, strict=True))))
        metrics = scrape()
        for pg, db in enumerate(probe.connections):
            pgs[pg]["version_after"] = db.execute("PRAGMA data_version").fetchone()[0]
            path, original = probe.paths[pg]
            current = path.stat()
            if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
                raise ValueError("metadata database replaced")
        result = dict(before_ns=before, after_ns=time.monotonic_ns(), pgs=pgs,
                      runtime={key: metrics.get(key) for key in GAUGES})
        result["runtime"].update({key: metrics[key] for key in RECOVERY_SAMPLE if key in metrics})
        if not complete(result, len(probe.connections)):
            raise ValueError("incomplete recovery probe")
        return result
    except (OSError, ValueError, TypeError, sqlite3.Error):
        return dict(before_ns=before, after_ns=time.monotonic_ns(), error="probe_failed")


def complete(sample, count=None):
    try:
        rows = sample["pgs"]
        if "error" in sample or not isinstance(rows, list) or not rows or (count is not None and len(rows) != count):
            return False
        for key in GAUGES:
            value = sample["runtime"][key]
            if type(value) is not int or value < 0:
                return False
        for pg, row in enumerate(rows):
            if (any(type(row[k]) is not int or row[k] < 0
                    for k in (*ROOTS, "pg", "epoch", "index", "hash", "version", "version_after"))
                    or row["pg"] != pg or any(row[k] > 1 for k in ROOTS)
                    or not 0 < row["epoch"] < 2**64 or row["index"] >= 2**64
                    or row["hash"] >= 2**64 or (not row["index"] and row["hash"])):
                return False
        return True
    except (KeyError, TypeError):
        return False


def active(sample):
    return (any(sample["runtime"][key] for key in GAUGES)
            or any(row["version"] != row["version_after"] or any(row[k] for k in ROOTS)
                   for row in sample["pgs"]))


def idle(sample, heads=None):
    count = len(heads) if heads is not None else None
    if not complete(sample, count) or active(sample):
        return False
    return heads is None or all(row[k] == head[k] for row, head in zip(sample["pgs"], heads, strict=True)
                                for k in ("epoch", "index", "hash"))


def wait_for_idle(probe, scrape, seconds, tail_ns, *, frontend=None, stream=None, deadline_ns=None):
    start = time.monotonic_ns()
    deadline = deadline_ns if deadline_ns is not None else tail_ns + seconds * 10**9
    attempts = 0
    first_busy = None
    if frontend and stream is None:
        raise ValueError("socket recovery requires an attempt stream")
    while True:
        # A late replicated command can still collect one bounded diagnostic
        # snapshot. The original deadline remains binding for its verdict.
        late = deadline_ns is not None and start >= deadline
        sample = frontend.snapshot(probe, None if late else deadline) if frontend else snapshot(probe, scrape)
        attempts += 1
        if frontend:
            print(json.dumps(dict(ordinal=attempts, sample=sample)), file=stream, flush=True)
        remaining = deadline - sample["after_ns"]
        if idle(sample) or remaining <= 0:
            if frontend:
                return dict(start_ns=start, attempts=attempts)
            return dict(start_ns=start, attempts=attempts, first_busy=first_busy, last=sample)
        if first_busy is None:
            first_busy = sample
        time.sleep(min(0.05, remaining / 1e9))


def inside(sample, lower, upper):
    return (isinstance(sample, dict) and type(sample.get("before_ns")) is int and type(sample.get("after_ns")) is int
            and lower <= sample["before_ns"] < sample["after_ns"] <= upper)


def verify(start, end, tail_ns):
    """Return the recovery verdict and the allowed window for verification GETs."""
    return verify_window(start, end, tail_ns, end["before_ns"], end["heads"])


def verify_window(start, observations, tail_ns, upper, heads):
    """A missing final log position prevents confirmation, even with idle probes."""
    try:
        opening = start["recovery"]
        seconds = start["recovery_timeout"]
        wait = observations["recovery"]
        last, final = wait["last"], wait["confirmation"]
        if (type(seconds) is not int or not 1 <= seconds <= 86400
                or not inside(opening, 0, start["before_ns"]) or not idle(opening, start["heads"])
                or type(wait["attempts"]) is not int or wait["attempts"] < 1
                or type(wait["start_ns"]) is not int or wait["start_ns"] < tail_ns
                or not inside(last, wait["start_ns"], upper)
                or not inside(final, last["after_ns"], upper)):
            raise ValueError
        first = wait["first_busy"]
        if wait["attempts"] == 1:
            if first is not None:
                raise ValueError
        elif not inside(first, wait["start_ns"], last["before_ns"]):
            raise ValueError
        elif "error" in first:
            if first["error"] != "probe_failed" or set(first) != {"error", "before_ns", "after_ns"}:
                raise ValueError
        elif not complete(first, len(start["heads"])) or not active(first):
            raise ValueError
        elapsed = last["after_ns"] - tail_ns
        if elapsed > seconds * 10**9:
            status = "timeout"
        elif (heads is None or not idle(last, heads) or not idle(final, heads)
              or any(a["version_after"] != b["version"]
                     for a, b in zip(last["pgs"], final["pgs"], strict=True))):
            # These two passes use the same connections. A database write
            # between them can invalidate a GET even at a fixed log index.
            status = "unconfirmed"
        else:
            status = "idle"
        return (dict(status=status, attempts=wait["attempts"], elapsed_us=elapsed // 1000),
                last["after_ns"], final["before_ns"])
    except (KeyError, TypeError, ValueError):
        return dict(status="invalid"), tail_ns, upper
