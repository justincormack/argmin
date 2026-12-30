# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only command history for a dedicated, unversioned standalone fixture."""

import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import re
import struct
import subprocess
import threading
import time

import _workload_rejections as rejections
import _workload_recovery as recovery
from _history_storage import crc64_nvme
from _workload_debt import Probe
from _workload_mutations import check_request_ids, validate_mutations

STATE = """
SELECT cluster_epoch, applied_log_index, applied_log_hash,
       EXISTS(SELECT 1 FROM metadata_command_pending_slot)
FROM metadata_command_replica_state WHERE singleton = 0
"""
ANCHOR = """
SELECT log_hash FROM metadata_command_log
WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
UNION ALL
SELECT log_hash FROM metadata_command_terminal_receipts
WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
"""
TAIL = """
SELECT log_index, previous_log_hash, log_hash, command_checksum, abandoned, command_bytes
FROM metadata_command_log WHERE cluster_epoch = ? AND pg_id = ?
AND log_index > ? AND log_index <= ? ORDER BY log_index
"""
FORMAT_VERSION = 4
MASK = (1 << 64) - 1
PUT = "CommitDirectPutObject"
DELETE = "DeleteObjectVersion"
# Other command kinds are outside the dedicated workload fixture.
BACKGROUND = {"Abandoned", "ReserveObjectGeneration", "ReleaseObjectGeneration",
              "DeleteObjectPayloadReclaim", "ReserveObjectVersion", "CreateStreamUpload",
              "AppendStreamSegment", "AbortStreamUpload"}


def log_hash(epoch, pg, index, previous, checksum):
    # Match metadata_command_log_hash and its frozen V1 vector in storage.
    tag = b"ARGMIN-METADATA-COMMAND-LOG-V1"
    return crc64_nvme(struct.pack("<I", len(tag)) + tag
                      + struct.pack("<QIQQQ", epoch, pg, index, previous, checksum))


def unsigned(value, maximum=MASK):
    return type(value) is int and 0 <= value <= maximum


def valid_position(row):
    return (all(unsigned(row.get(k)) for k in ("epoch", "index", "hash"))
            and row["epoch"] > 0 and (row["index"] > 0 or row["hash"] == 0))


def record_history(stack, args, schedules, original, server_identity, runtime):
    # A metrics scrape can outlast the retention of a complete log segment.
    # The reader owns its SQLite connections and must finish preflight before
    # the first client starts. An interrupted run has no closing watermark.
    ready = threading.Event()
    stop = threading.Event()
    pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
    stack.callback(stop.set)
    exited = None
    reads = {}
    launches = json.loads((args.output / "launch.json").read_text())

    # Separate connections on this thread let the log reader keep polling
    # while a metrics request or verification GET is in progress.
    probe = Probe(stack, args.data_dir, int(original.split(":")[0]), launches["foreground"]["manifest"])
    opening = recovery.snapshot(probe, runtime)
    if not recovery.idle(opening):
        raise ValueError("publication recovery preflight requires idle storage and HTTP gauges")
    drain = {}

    def record():
        with ExitStack() as resources:
            history = History(resources, args, launches, original, server_identity, opening)
            ready.set()
            while not stop.wait(0.002):
                history.sample()
            if exited is not None:
                history.sample("end", exited, reads, drain)

    future = pool.submit(record)
    future.add_done_callback(lambda _: ready.set())
    ready.wait()

    def check(exited_ns=None):
        nonlocal exited
        if exited_ns is not None:
            # Keep the reader polling through the post-tail GETs.
            tail_ns = exited_ns + args.audit_publications * 10**9
            drain.update(recovery.wait_for_idle(probe, runtime, args.recovery_timeout, tail_ns))
            reads.update(rejections.capture(args, schedules, launches))
            drain["confirmation"] = recovery.snapshot(probe, runtime)
            exited = exited_ns
            stop.set()
        if stop.is_set() or future.done():
            future.result()

    check()
    return check


class History:
    def __init__(self, stack, args, launches, original, server_identity, opening):
        self.recovery_timeout = args.recovery_timeout
        self.original = original
        self.server_identity = server_identity
        self.changed = False
        manifest = launches["foreground"]["manifest"]
        self.probe = Probe(stack, args.data_dir, int(original.split(":")[0]), manifest)
        self.out = stack.enter_context((args.output / "publications.jsonl").open("x"))
        self.decoder = stack.enter_context(subprocess.Popen(
            [args.publication_decoder], stdin=subprocess.PIPE, stdout=subprocess.PIPE))
        self.heads = []
        self.watermark_count = 0
        self.runs = {name: launch["schedule"]["mutation_run"] for name, launch in launches.items()}
        self.sample("start", drain=opening)

    def sample(self, boundary=None, exited_ns=None, reads=None, drain=None):
        before = time.monotonic_ns()
        heads = []
        for pg, db in enumerate(self.probe.connections):
            path, original = self.probe.paths[pg]
            current = path.stat()
            if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
                raise ValueError(f"publication database replaced in PG {pg}")
            # Read the watermark and rows under one short snapshot. Release
            # it before decoding so the collector never pins a recording run.
            db.execute("BEGIN")
            try:
                epoch, index, digest, pending = db.execute(STATE).fetchone()
                heads.append(dict(epoch=epoch, index=index, hash=digest & MASK, pending=pending))
                if boundary == "start":
                    if pending:
                        raise ValueError(f"pending command before workload in PG {pg}")
                    # A checkpoint may already have compacted the initial
                    # position. Only its hash is needed to anchor the window.
                    anchors = db.execute(ANCHOR, (epoch, pg, index)).fetchall() if index else [(0,)]
                    if not anchors or any(h != digest for (h,) in anchors):
                        raise ValueError(f"invalid initial publication hash in PG {pg} at {index}")
                    continue
                old = self.heads[pg]
                if epoch != old["epoch"] or index < old["index"]:
                    raise ValueError(f"publication history reset in PG {pg}")
                if old["index"] == index:
                    if old["hash"] != digest & MASK:
                        raise ValueError(f"publication hash changed at fixed index in PG {pg}")
                    continue
                rows = db.execute(TAIL, (epoch, pg, old["index"], index)).fetchall()
            finally:
                db.rollback()
            applied_hash = None
            for n, previous, stored, checksum, abandoned, data in rows:
                previous &= MASK
                self.decoder.stdin.write(str(previous).encode() + b" " + base64.b64encode(data) + b"\n")
                self.decoder.stdin.flush()
                row = json.loads(self.decoder.stdout.readline())
                if ((row["epoch"], row["pg"], row["index"], row["hash"], row["checksum"],
                     row["kind"] == "Abandoned") != (epoch, pg, n, stored & MASK, checksum & MASK, abandoned)):
                    raise ValueError(f"command identity or checksum mismatch in PG {pg} at {n}")
                if n == index:
                    applied_hash = row["hash"]
                print(json.dumps(dict(row, previous=previous)), file=self.out)
            # Persist the observation before accepting a new cursor. A later
            # valid advance must never erase this snapshot's discrepancy.
            self.watermark_count += 1
            print(json.dumps(dict(watermark=pg, ordinal=self.watermark_count, **heads[pg])), file=self.out)
            if applied_hash is None:
                raise ValueError(f"missing applied publication row in PG {pg} at {index}")
            if applied_hash != digest & MASK:
                raise ValueError(f"applied publication hash mismatch in PG {pg} at {index}")
        # The same SQLite files can be reopened by another server. Check
        # after every pass, including the final snapshot after all GETs.
        identity = self.server_identity()
        if identity != self.original:
            if boundary == "start":
                raise ValueError("server changed during publication preflight")
            self.changed = True
        if boundary:
            record = dict(boundary=boundary, server_identity=identity, format_version=FORMAT_VERSION,
                          heads=heads, runs=self.runs, before_ns=before, exited_ns=exited_ns,
                          after_ns=time.monotonic_ns())
            record["recovery"] = drain
            if boundary == "start":
                record["recovery_timeout"] = self.recovery_timeout
            if boundary == "end":
                record["server_changed"] = self.changed
                record["watermark_count"] = self.watermark_count
                record["rejection_reads"] = reads if reads is not None else {}
            print(json.dumps(record), file=self.out)
        self.out.flush()
        self.heads = heads


def request_issues(attempts, commands):
    """Match unique committed commands to HTTP attempts, including rejected attempts."""
    issues = set()
    by_request = {}
    for key, attempt in attempts:
        request = attempt.get("request_id")
        if not isinstance(request, str) or not re.fullmatch(r"[0-9A-Z]{16}", request):
            issues.add("invalid_attempt_request")
        elif request in by_request:
            issues.add("ambiguous_request")
        else:
            by_request[request] = key, attempt

    published = Counter()
    last = {}
    for row in commands:
        if row["kind"] not in (PUT, DELETE):
            continue
        request = row.get("request_id")
        if not isinstance(request, str) or request not in by_request:
            issues.add("uncorrelated_publication")
            continue
        key, attempt = by_request[request]
        published[request] += 1
        if published[request] > 1:
            issues.add("duplicate_request_publication")
        if attempt["error"] is not None:
            disposition = "rejected" if attempt["error"] == "SlowDown" else "failed"
            issues.add(f'{disposition}_{attempt["op"].lower()}_published')
        op = "PUT" if row["kind"] == PUT else "DELETE"
        marker = attempt["id"] if op == "PUT" else None
        if (attempt["op"] != op or key != (row["bucket"], row["key"])
                or row["marker"] != marker):
            issues.add("wrong_request_publication")
            continue
        # A single worker owns each key and never overlaps its requests.
        # Even two successful DELETEs of the same key have a fixed order.
        position = attempt["sequence"], attempt["attempt"]
        if key in last:
            pg, prior = last[key]
            if pg != row["pg"] or prior >= position:
                issues.add("invalid_request_order")
        last[key] = row["pg"], position
    if any(a["error"] is None and not published[r] for r, (_, a) in by_request.items()):
        issues.add("missing_request_publication")
    return issues


def reconcile(launches, reports, observations, tail_seconds):
    """Check logical publications and, from format 2, originating HTTP attempts."""
    if not launches or set(launches) != set(reports) or not 1 <= tail_seconds <= 86400:
        raise ValueError("incomplete publication run")
    attempts = []
    expected = {}
    rejected_delete = False
    deletes = Counter()
    runs = {}
    issues = set()
    for name, launch in launches.items():
        report = reports[name]
        try:
            validate_mutations(report, **launch)
        except (KeyError, TypeError, ValueError):
            # A lost request ID must not suppress a known publication.
            issues.add("invalid_client_evidence")
        manifest = launch["manifest"]
        runs[name] = launch["schedule"]["mutation_run"]
        for attempt in report["mutations"]:
            key = (manifest["dataset"]["bucket"], f'{manifest["namespace"]}/objects/{attempt["index"]:08}')
            attempts.append((key, attempt))
            if attempt["op"] == "PUT":
                if attempt["id"] in expected:
                    issues.add("ambiguous_mutation")
                if attempt["error"] not in (None, "SlowDown"):
                    issues.add("unresolved_put")
                expected[attempt["id"]] = key, attempt["error"]
            elif attempt["error"] is None:
                # Generator DELETEs always target a live key.
                deletes[key] += 1
            elif attempt["error"] == "SlowDown":
                rejected_delete = True
            else:
                issues.add("unresolved_delete")

    try:
        check_request_ids(reports.values())
    except ValueError:
        issues.add("invalid_client_evidence")
    if len(set(runs.values())) != len(runs):
        raise ValueError("duplicate publication run ID")
    records = iter(observations)
    start = next(records, {})
    if (start.get("boundary") != "start" or start["runs"] != runs or not start["heads"]
            or any(h["pending"] or not valid_position(h) for h in start["heads"])):
        raise ValueError("missing or invalid initial publication watermark")
    heads = [(h["epoch"], h["index"], h["hash"]) for h in start["heads"]]
    # Unversioned archives had no completeness claim. Require both
    # boundaries to agree so losing the closing count cannot downgrade a run.
    versioned = "format_version" in start
    if versioned and (type(start["format_version"]) is not int or start["format_version"] not in (1, 2, 3, FORMAT_VERSION)):
        raise ValueError("unsupported publication evidence format")
    watermark_count = 0
    marked = heads.copy()
    gaps = 0
    seen = {}
    puts = Counter()
    removed = Counter()
    end = None
    for row in records:
        if end is not None:
            raise ValueError("publication data after end watermark")
        if "boundary" in row:
            end = row
            continue
        if "watermark" in row:
            pg = row["watermark"]
            watermark_count += 1
            if versioned:
                if not unsigned(row.get("ordinal")) or row["ordinal"] != watermark_count:
                    issues.add("incomplete_watermarks")
            elif "ordinal" in row:
                issues.add("unexpected_watermark_format")
            if (not unsigned(pg, len(heads) - 1) or not valid_position(row)
                    or heads[pg] != (row["epoch"], row["index"], row["hash"])
                    or row["index"] <= marked[pg][1]):
                issues.add("invalid_applied_watermark")
            else:
                marked[pg] = heads[pg]
            continue
        pg, epoch, index = row["pg"], row["epoch"], row["index"]
        if not unsigned(pg, len(heads) - 1):
            raise ValueError("unexpected publication PG")
        if not unsigned(epoch) or not epoch or not unsigned(index) or not index:
            raise ValueError("invalid publication command position")
        if (not all(unsigned(row.get(k)) for k in ("previous", "checksum", "hash"))
                or log_hash(epoch, pg, index, row["previous"], row["checksum"]) != row["hash"]):
            issues.add("invalid_command_hash")
        identity = epoch, pg, index
        if identity in seen:
            if seen[identity] != row:
                issues.add("conflicting_command")
            continue
        seen[identity] = row
        if heads[pg] != (epoch, index - 1, row.get("previous")):
            gaps += 1
            issues.add("history_gap")
        heads[pg] = epoch, index, row.get("hash")
        if row["kind"] in BACKGROUND:
            continue
        if row["kind"] not in (PUT, DELETE):
            issues.add("unexpected_command")
            continue
        key = row["bucket"], row["key"]
        if row["kind"] == DELETE:
            removed[key] += 1
            continue
        marker = row["marker"]
        puts[marker] += 1
        if marker not in expected:
            issues.add("unknown_put")
            continue
        target, error = expected[marker]
        if target != key:
            issues.add("wrong_put_key")
        if error is not None:
            issues.add("rejected_put_published" if error == "SlowDown" else "failed_put_published")
        if puts[marker] > 1:
            issues.add("duplicate_put")

    if versioned:
        if (not end or type(end.get("format_version")) is not int or end["format_version"] != start["format_version"]
                or not unsigned(end.get("watermark_count")) or end["watermark_count"] != watermark_count
                or marked != heads):
            issues.add("incomplete_watermarks")
    elif end and ("format_version" in end or "watermark_count" in end):
        issues.add("unexpected_watermark_format")
    if (not end or end.get("boundary") != "end" or end["runs"] != runs
            or end["exited_ns"] < start["after_ns"]
            or end["before_ns"] - end["exited_ns"] < tail_seconds * 1_000_000_000
            or any(h["pending"] or not valid_position(h) for h in end["heads"])
            or heads != [(h["epoch"], h["index"], h["hash"]) for h in end["heads"]]):
        issues.add("incomplete_end_watermark")
    if any(error is None and not puts[marker] for marker, (_, error) in expected.items()):
        issues.add("missing_put")
    if start.get("format_version") in (2, 3, 4):
        issues.update(request_issues(attempts, seen.values()))
    else:
        if rejected_delete:
            issues.add("unresolved_delete")
        if any("request_id" in row for row in seen.values()):
            issues.add("unexpected_request_format")
    if deletes != removed:
        issues.add("delete_count_mismatch")
    extra = {}
    if start.get("format_version") != 4 and ("recovery" in start or "recovery" in (end or {})):
        issues.add("unexpected_recovery_evidence")
    if start.get("format_version") in (3, 4):
        if (not end or not isinstance(start.get("server_identity"), str)
                or not re.fullmatch(r"[1-9][0-9]*:[0-9]+", start["server_identity"])
                or end.get("server_identity") != start["server_identity"]
                or end.get("server_changed") is not False):
            issues.add("server_identity_changed")
        if end:
            earliest = end["exited_ns"] + tail_seconds * 1_000_000_000
            latest = end["before_ns"]
            if start["format_version"] == 4:
                summary, earliest, latest = recovery.verify(start, end, earliest)
                extra["recovery"] = summary
                if summary["status"] != "idle":
                    issues.add("recovery_" + summary["status"])
            extra["rejection_reads"], read_issues = rejections.verify(
                launches, reports, end.get("rejection_reads"), earliest, latest)
            issues.update(read_issues)
        else:
            issues.add("incomplete_rejection_reads")
    elif end and "rejection_reads" in end:
        issues.add("unexpected_rejection_reads")
    return dict(**extra, format_version=start.get("format_version"), watermarks=watermark_count,
                commands=len(seen), gaps=gaps, puts=sum(puts.values()), deletes=sum(removed.values()),
                tail_seconds=tail_seconds, issues=sorted(issues))
