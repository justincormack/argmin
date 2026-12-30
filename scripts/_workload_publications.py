# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only command history for a dedicated, unversioned standalone fixture."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
import json
from pathlib import Path
import re
import sqlite3
import struct
import sys
import threading
import time

import _workload_metrics as metrics
import _workload_rejections as rejections
import _workload_recovery as recovery
from _history_storage import crc64_nvme
from _workload_debt import Probe
from _workload_log import LogReader, MASK
from _workload_mutations import check_request_ids, validate_mutations

FORMAT_VERSION = 4
SOCKET_VERSION = metrics.STREAM_VERSION
SOCKET_VERSIONS = (5, SOCKET_VERSION)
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
    frontend = getattr(args, "frontend", None)

    def snapshot():
        return frontend.snapshot(probe) if frontend else recovery.snapshot(probe, runtime)

    opening = snapshot()
    if not recovery.idle(opening):
        raise ValueError("publication recovery preflight requires idle storage and HTTP gauges")
    drain = {}

    def record():
        with ExitStack() as resources:
            history = History(resources, args, launches, original, server_identity, opening)
            ready.set()
            while not stop.wait(0.002):
                history.sample()
                if history.scan_failed:
                    stop.wait()
                    break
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
            output = (args.output / "recovery.jsonl").open("x") if frontend else nullcontext()
            with output as stream:
                drain.update(recovery.wait_for_idle(probe, runtime, args.recovery_timeout, tail_ns,
                                                    frontend=frontend, stream=stream))
            reads.update(rejections.capture(args, schedules, launches))
            drain["confirmation"] = snapshot()
            exited = exited_ns
            stop.set()
        if stop.is_set() or future.done():
            future.result()

    check()
    return check


class History(LogReader):
    format_version = FORMAT_VERSION
    scan_failed = False

    def __init__(self, stack, args, launches, original, server_identity, opening):
        if "source" in opening:
            self.format_version = SOCKET_VERSION
        self.recovery_timeout = args.recovery_timeout
        self.original = original
        self.server_identity = server_identity
        self.changed = False
        manifest = launches["foreground"]["manifest"]
        self.probe = Probe(stack, args.data_dir, int(original.split(":")[0]), manifest)
        self.out = stack.enter_context((args.output / "publications.jsonl").open("x"))
        self.open_log(stack, args.publication_decoder)
        self.runs = {name: launch["schedule"]["mutation_run"] for name, launch in launches.items()}
        self.sample("start", drain=opening)

    def sample(self, boundary=None, exited_ns=None, reads=None, drain=None):
        before = time.monotonic_ns()
        # A broken command stream cannot be resumed, but generation reads
        # and completed probes still belong in the failed audit.
        try:
            heads = [] if self.scan_failed else self.scan(boundary)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
            if boundary == "start" or self.format_version not in SOCKET_VERSIONS:
                raise
            self.scan_failed = True
            heads = []
        # The same SQLite files can be reopened by another server. Check
        # after every pass, including the final snapshot after all GETs.
        identity = self.server_identity()
        if identity != self.original:
            if boundary == "start":
                raise ValueError("server changed during publication preflight")
            self.changed = True
        if boundary:
            record = dict(boundary=boundary, server_identity=identity, format_version=self.format_version,
                          heads=heads, runs=self.runs, before_ns=before, exited_ns=exited_ns,
                          after_ns=time.monotonic_ns())
            record["recovery"] = drain
            if boundary == "start":
                record["recovery_timeout"] = self.recovery_timeout
            if boundary == "end":
                if self.scan_failed:
                    record["reader_error"] = "scan_failed"
                record["server_changed"] = self.changed
                record["watermark_count"] = self.watermark_count
                record["rejection_reads"] = reads if reads is not None else {}
            print(json.dumps(record), file=self.out)
        self.out.flush()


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

    published = {}
    last = {}
    for row in commands:
        if row["kind"] not in (PUT, DELETE):
            continue
        request = row.get("request_id")
        if not isinstance(request, str) or request not in by_request:
            issues.add("uncorrelated_publication")
            continue
        key, attempt = by_request[request]
        identity = row["epoch"], row["pg"], row["index"]
        if published.setdefault(request, identity) != identity:
            issues.add("duplicate_request_publication")
        op = "PUT" if row["kind"] == PUT else "DELETE"
        if attempt["error"] is not None:
            disposition = "rejected" if attempt["error"] == "SlowDown" else "failed"
            operation = attempt.get("op")
            if operation not in ("PUT", "DELETE"):
                operation = op
            issues.add(f"{disposition}_{operation.lower()}_published")
        marker = attempt.get("id") if op == "PUT" else None
        if (attempt.get("op", op) != op or (key is not None and key != (row["bucket"], row["key"]))
                or (op == "DELETE" or marker is not None) and row["marker"] != marker):
            issues.add("wrong_request_publication")
            continue
        # A single worker owns each key and never overlaps its requests.
        # Even two successful DELETEs of the same key have a fixed order.
        position = attempt.get("sequence"), attempt.get("attempt")
        if key is None or not all(unsigned(n) for n in position):
            continue
        if key in last:
            previous, prior = last[key]
            if previous != identity and (previous[1] != row["pg"] or prior >= position):
                issues.add("invalid_request_order")
        last[key] = identity, position
    if any(a["error"] is None and r not in published for r, (_, a) in by_request.items()):
        issues.add("missing_request_publication")
    return issues


def read_history(observations, runs, tail_seconds):
    """Check one storage node's complete stream, independently of client outcomes."""
    issues = set()
    records = iter(observations)
    start = next(records, {})
    if (start.get("boundary") != "start" or start["runs"] != runs or not start["heads"]
            or any(h["pending"] or not valid_position(h) for h in start["heads"])):
        raise ValueError("missing or invalid initial publication watermark")
    heads = [(h["epoch"], h["index"], h["hash"]) for h in start["heads"]]
    # Unversioned archives had no completeness claim. Require both
    # boundaries to agree so losing the closing count cannot downgrade a run.
    versioned = "format_version" in start
    if versioned and (type(start["format_version"]) is not int
                      or start["format_version"] not in (1, 2, 3, FORMAT_VERSION, *SOCKET_VERSIONS)):
        raise ValueError("unsupported publication evidence format")
    watermark_count = 0
    marked = heads.copy()
    gaps = 0
    seen = {}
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
            if row not in seen[identity]:
                issues.add("conflicting_command")
                seen[identity].append(row)
            continue
        seen[identity] = [row]
        if heads[pg] != (epoch, index - 1, row.get("previous")):
            gaps += 1
            issues.add("history_gap")
        heads[pg] = epoch, index, row.get("hash")
    if versioned:
        if (not end or type(end.get("format_version")) is not int or end["format_version"] != start["format_version"]
                or not unsigned(end.get("watermark_count")) or end["watermark_count"] != watermark_count
                or marked != heads):
            issues.add("incomplete_watermarks")
    elif end and ("format_version" in end or "watermark_count" in end):
        issues.add("unexpected_watermark_format")
    if end and tail_seconds is None:
        # A replicated common tail is expressed on each host's own clock.
        # The replica verifier independently reconstructs this bound.
        window = end.get("window")
        if (not isinstance(window, dict) or not unsigned(window.get("tail_ns"))
                or not start["after_ns"] <= window["tail_ns"] <= end["before_ns"]):
            issues.add("incomplete_end_watermark")
    elif end and (end["exited_ns"] < start["after_ns"]
                  or end["before_ns"] - end["exited_ns"] < tail_seconds * 1_000_000_000):
        issues.add("incomplete_end_watermark")
    if (not end or end.get("boundary") != "end" or end["runs"] != runs
            or any(h["pending"] or not valid_position(h) for h in end["heads"])
            or heads != [(h["epoch"], h["index"], h["hash"]) for h in end["heads"]]):
        issues.add("incomplete_end_watermark")
    return start, end, seen, watermark_count, gaps, issues


def audit_attempts(launches, reports, seen, version):
    """Reconcile unique commands after validating and collapsing replica histories."""
    attempts = []
    marker_outcomes = {}
    required_puts = set()
    rejected_delete = False
    deletes = Counter()
    issues = set()
    for name, launch in launches.items():
        report = reports[name]
        try:
            validate_mutations(report, launch["manifest"], launch["schedule"])
        except (KeyError, TypeError, ValueError):
            # A lost request ID must not suppress a known publication.
            issues.add("invalid_client_evidence")
        manifest = launch["manifest"]
        rows = report.get("mutations")
        if not isinstance(rows, list):
            continue
        for attempt in rows:
            # Missing outcome is not success. Keep the marker and request
            # joins independent when only one identifier survived.
            if not isinstance(attempt, dict) or "error" not in attempt:
                continue
            index = attempt.get("index")
            key = None
            if unsigned(index, manifest["dataset"]["objects"] - 1):
                key = (manifest["dataset"]["bucket"], f'{manifest["namespace"]}/objects/{index:08}')
            attempts.append((key, attempt))
            op, error = attempt.get("op"), attempt["error"]
            # A durable PUT can establish a missing operation. Only an
            # explicit client PUT can establish that a publication is owed.
            marker = attempt.get("id")
            if op in ("PUT", None) and isinstance(marker, str) and marker:
                if marker in marker_outcomes:
                    issues.add("ambiguous_mutation")
                marker_outcomes.setdefault(marker, []).append((key, error))
                if op == "PUT" and error is None:
                    required_puts.add(marker)
            if op == "PUT" and error not in (None, "SlowDown"):
                issues.add("unresolved_put")
            elif op == "DELETE":
                if error is None:
                    if key is not None:
                        deletes[key] += 1
                elif error == "SlowDown":
                    rejected_delete = True
                else:
                    issues.add("unresolved_delete")

    try:
        check_request_ids(reports.values())
    except (KeyError, TypeError, ValueError):
        issues.add("invalid_client_evidence")
    puts = {}
    removed = Counter()
    # Keep every distinct account of a disputed position. A conflicting
    # abandonment must never hide evidence of publication at that position.
    commands = []
    put_count = delete_count = 0
    for position in sorted(seen):
        variants = seen[position]
        if len(variants) > 1:
            variants = sorted(variants, key=lambda row: json.dumps(row, sort_keys=True))
        commands.extend(variants)
        # Count positions, not different descriptions of the same commit.
        put_count += any(row["kind"] == PUT for row in variants)
        deleted_keys = {(row["bucket"], row["key"]) for row in variants if row["kind"] == DELETE}
        delete_count += bool(deleted_keys)
        removed.update(deleted_keys)
    for row in commands:
        if row["kind"] in BACKGROUND:
            continue
        if row["kind"] not in (PUT, DELETE):
            issues.add("unexpected_command")
            continue
        key = row["bucket"], row["key"]
        if row["kind"] == DELETE:
            continue
        marker = row["marker"]
        identity = row["epoch"], row["pg"], row["index"]
        if puts.setdefault(marker, identity) != identity:
            issues.add("duplicate_put")
        if marker not in marker_outcomes:
            issues.add("unknown_put")
            continue
        for target, error in marker_outcomes[marker]:
            if target is not None and target != key:
                issues.add("wrong_put_key")
            if error is not None:
                issues.add("rejected_put_published" if error == "SlowDown" else "failed_put_published")

    if required_puts - puts.keys():
        issues.add("missing_put")
    if version in (2, 3, 4, *SOCKET_VERSIONS):
        issues.update(request_issues(attempts, commands))
    else:
        if rejected_delete:
            issues.add("unresolved_delete")
        if any("request_id" in row for row in commands):
            issues.add("unexpected_request_format")
    if deletes != removed:
        issues.add("delete_count_mismatch")
    return put_count, delete_count, issues


def reconcile(launches, reports, observations, tail_seconds, *, directory=None, timeline=None):
    """Check logical publications and, from format 2, originating HTTP attempts."""
    if not launches or set(launches) != set(reports) or not 1 <= tail_seconds <= 86400:
        raise ValueError("incomplete publication run")
    runs = {name: launch["schedule"]["mutation_run"] for name, launch in launches.items()}
    if len(set(runs.values())) != len(runs):
        raise ValueError("duplicate publication run ID")
    start, end, seen, watermark_count, gaps, issues = read_history(observations, runs, tail_seconds)
    puts, removed, findings = audit_attempts(launches, reports, seen, start.get("format_version"))
    issues.update(findings)
    extra = {}
    socket_mode = start.get("format_version") in SOCKET_VERSIONS
    if end and "reader_error" in end:
        issues.add("history_reader_failed")
    if socket_mode:
        expected = dict(tail_seconds=tail_seconds, recovery_timeout=start.get("recovery_timeout"))
        source = launches.get("foreground", {}).get("metrics_source")
        for launch in launches.values():
            if (not metrics.valid_source(launch.get("metrics_source"))
                    or launch["metrics_source"] != source):
                issues.add("inconsistent_metrics_source")
            window = launch.get("publication_window")
            if window != expected or not all(type(n) is int for n in window.values()):
                issues.add("inconsistent_recovery_budget")
    elif any("metrics_source" in launch or "publication_window" in launch for launch in launches.values()):
        issues.add("missing_socket_evidence")
    if start.get("format_version") not in (4, *SOCKET_VERSIONS) and ("recovery" in start or "recovery" in (end or {})):
        issues.add("unexpected_recovery_evidence")
    if start.get("format_version") in (3, 4, *SOCKET_VERSIONS):
        if (not end or not isinstance(start.get("server_identity"), str)
                or not re.fullmatch(r"[1-9][0-9]*:[0-9]+", start["server_identity"])
                or end.get("server_identity") != start["server_identity"]
                or end.get("server_changed") is not False):
            issues.add("server_identity_changed")
        if end:
            earliest = end["exited_ns"] + tail_seconds * 1_000_000_000
            latest = end["before_ns"]
            if start["format_version"] in (4, *SOCKET_VERSIONS):
                if socket_mode:
                    summary, earliest, latest = metrics.verify_capture(
                        start, end, earliest, source, directory, timeline, issues)
                else:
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
                commands=len(seen), gaps=gaps, puts=puts, deletes=removed,
                tail_seconds=tail_seconds, issues=sorted(issues))


def replay(directory):
    """Recompute publication correctness independently of the client exit verdict."""
    def read(name):
        return json.loads((directory / f"{name}.json").read_text())

    launches = read("launch")
    if set(launches) not in ({"foreground"}, {"foreground", "interference"}):
        raise ValueError("unexpected standalone clients")
    reports = {name: read(name) for name in launches}
    timeline = read("timeline")
    saved = timeline["publications"]
    primary = launches["foreground"]
    tail = primary.get("publication_window", saved)["tail_seconds"]
    with (directory / "publications.jsonl").open() as history:
        result = reconcile(launches, reports, map(json.loads, history), tail,
                           directory=directory, timeline=timeline)
    issues = set(result["issues"])
    if result != saved:
        issues.add("publication_summary_mismatch")
    result["issues"] = sorted(issues)
    return result


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 scripts/_workload_publications.py RUN_DIRECTORY")
    try:
        result = replay(Path(sys.argv[1]))
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
        sys.exit(f"invalid publication evidence: {exc}")
    print(json.dumps(result, sort_keys=True))
    sys.exit(int(bool(result["issues"])))
