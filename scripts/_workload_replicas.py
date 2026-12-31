# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Replay a multihost publication audit from its private run directory."""

import json
from pathlib import Path
import re
import sys

import _workload_deadline as deadline
import _workload_metrics as metrics
import _workload_reclaims as reclaims
import _workload_recovery as recovery
import _workload_rejections as rejections
from _workload_distributed import partition, validate_plan, validate_report
from _workload_publications import audit_attempts, read_history, unsigned, valid_position


def acting_sets(routing, storage, hosts):
    width = storage["ec_data_shards"] + storage["ec_parity_shards"]
    routes = routing["routes"]
    if (not unsigned(routing["epoch"]) or not routing["epoch"] or width < 2
            or len(routes) != storage["pg_count"] or not routes):
        raise ValueError("invalid publication routing")
    for pg, route in enumerate(routes):
        actors = route["actors"]
        if (route["pg"] != pg or not unsigned(route["epoch"], routing["epoch"]) or not route["epoch"]
                or len(actors) != width or len(set(actors)) != width or route["primary"] not in actors
                or any(not unsigned(n, hosts) or not n for n in actors)):
            raise ValueError(f"invalid acting set for PG {pg}")
    return routes


def preflight(launch, runs):
    """Require one stable, fully serving map and matching anchors before dispatch."""
    openings = launch["publication_audit"]["openings"]
    hosts = len(launch["hosts"])
    if not hosts or len(openings) != hosts:
        raise ValueError("missing replica preflight")
    routing = openings[0]["routing"]
    routes = acting_sets(routing, launch["storage"], hosts)
    audit = launch["publication_audit"]
    recovering = audit["version"] in (2, 3, 4)
    version = {1: 2, 2: 4, 3: 6, 4: 6}[audit["version"]]
    if recovering:
        seconds = audit.get("recovery_timeout")
        if not unsigned(seconds, 86400) or not seconds:
            raise ValueError("invalid recovery timeout")
    elif "recovery_timeout" in audit:
        raise ValueError("unexpected recovery timeout")
    for i, (row, processes) in enumerate(zip(openings, launch["roles_before"], strict=True)):
        roles = {name: data["identity"] for name, data in processes.items()}
        if (set(roles) != {"storage", "frontend", "control"} or row["roles"] != roles
                or any(not re.fullmatch("[1-9][0-9]*:[0-9]+", v) for v in roles.values())
                or row["routing"] != routing or row["runs"] != runs
                or row["boundary"] != "start" or row["format_version"] != version
                or len(row["heads"]) != len(routes)
                or any(h["pending"] or not valid_position(h) for h in row["heads"])):
            raise ValueError("invalid replica preflight")
        if recovering:
            if (row["endpoint"] != launch["endpoints"][i] or row["recovery_timeout"] != seconds
                    or not recovery.idle(row["recovery"], row["heads"])
                    or not recovery.inside(row["recovery"], 0, row["before_ns"])):
                raise ValueError("invalid recovery preflight")
            if audit["version"] in (3, 4):
                source = row["recovery"]["source"]
                if (not metrics.valid_source(source) or source["server"] != roles["frontend"]
                        or source["host"] != launch["hosts"][i]["host"]
                        or source["path"] != f"{audit['socket_root']}/fe-{i+1}.sock"
                        or not metrics.valid_probe(row["recovery"], source, len(routes))):
                    raise ValueError("wrong recovery socket")
    for pg, route in enumerate(routes):
        heads = [openings[n-1]["heads"][pg] for n in route["actors"]]
        # Reclaim inventories have their own checks. A bad inventory must
        # not discard an independently identifiable publication violation.
        if any(h["epoch"] != route["epoch"] or h["index"] != heads[0]["index"]
               or h["hash"] != heads[0]["hash"] for h in heads):
            raise ValueError(f"replicas disagree at preflight in PG {pg}")
    return routes


def socket_recovery(opening, closing, observed, tail, clock, stream, issues):
    source = opening["recovery"]["source"]
    recorded = observed["recorded_ns"]
    window = observed["window"]
    if closing and (window != closing.get("window") or recorded > closing["before_ns"]):
        issues.add("invalid_recovery_observations")
    end = dict(before_ns=recorded, heads=closing["heads"] if closing else None,
               recovery=observed["recovery"])
    summary, lower, upper = metrics.verify(dict(opening, server_identity=opening["roles"]["frontend"]),
                                           end, window["tail_ns"], source, stream)
    if not clock or summary["status"] == "invalid":
        summary["status"] = "invalid"
        return summary, lower, upper, None
    anchor, exits, timing = clock
    ack = timing["completed_ns"]
    start = deadline.bounds(anchor, observed["recovery"]["start_ns"])
    finish = deadline.bounds(anchor, lower)
    status = deadline.classify(exits, start, finish, tail, opening["recovery_timeout"])
    if (anchor["boot"] != source["boot_id"] or anchor["remote_ns"] < opening["after_ns"]
            or (closing and not closing["before_ns"] <= closing["after_ns"] <= timing["after"]["remote_ns"])
            or not lower <= ack <= upper
            or deadline.event_bounds(anchor, timing["after"], ack)[0] > timing["ack_ns"]):
        issues.add("invalid_recovery_acknowledgement")
        status = "invalid"
    if status != "idle":
        summary["status"] = status
    summary["finish_bounds_ns"] = list(finish)
    return summary, lower, upper, ack


def verify_recovery(histories, evidence, tail, clients, reports, issues, clocks=None, directory=None):
    # Monotonic clocks on different machines cannot be compared. Each
    # phase echoes the preceding acknowledgements in host order.
    hosts = len(evidence)
    waits = [None] * hosts
    reads = [None] * hosts
    summaries = [None] * hosts
    windows = [None] * hosts
    requests = {a["request_id"] for report in reports.values() for a in report["mutations"]
                if isinstance(a, dict) and isinstance(a.get("request_id"), str)}
    for number, (opening, closing, _) in histories.items():
        i = number - 1
        # Earlier captures kept these observations in the closing record.
        observed = evidence[i].get("observations")
        if observed is None and closing and "recovery" in closing:
            observed = dict(closing, recorded_ns=closing["before_ns"])
        if not isinstance(observed, dict):
            issues.add("missing_recovery_observations")
            continue
        if observed.get("runs") != opening["runs"]:
            issues.add("invalid_recovery_observations")
        if clocks is not None:
            try:
                summary, lower, upper, ack = socket_recovery(
                    opening, closing, observed, tail, clocks[i], directory / f"recovery-{i}.jsonl", issues)
            except (KeyError, TypeError, ValueError, AttributeError):
                issues.add("invalid_recovery_observations")
                summary, lower, upper, ack = dict(status="invalid"), 0, 2**64, None
        else:
            recorded, exited = observed.get("recorded_ns"), observed.get("exited_ns")
            if (not unsigned(exited) or exited < opening["after_ns"]
                    or not unsigned(recorded) or recorded < exited + tail * 10**9):
                issues.add("invalid_recovery_observations")
                continue
            if closing and (exited != closing["exited_ns"] or recorded > closing["before_ns"]):
                issues.add("invalid_recovery_observations")
            heads = closing["heads"] if closing else None
            summary, lower, upper = recovery.verify_window(opening, observed, exited + tail * 10**9, recorded, heads)
            ack = lower
        summaries[i] = summary
        if summary["status"] != "idle":
            issues.add("recovery_" + summary["status"])
        # The deadline verdict takes priority over idleness. Report missing
        # observations independently even on a known timeout.
        if clocks is None and summary["status"] == "timeout" and any(
                not recovery.complete(observed["recovery"][key], len(opening["heads"]))
                for key in ("last", "confirmation")):
            issues.add("incomplete_recovery_probes")
        if (observed.get("endpoint") != opening["endpoint"]
                or closing and closing.get("endpoint") != opening["endpoint"]):
            issues.add("recovery_endpoint_changed")
        window = windows[i] = observed.get("read_window")
        if not recovery.inside(window, lower, upper):
            issues.add("invalid_read_window")
        else:
            waits[i] = ack
            reads[i] = window["after_ns"]
            lower, upper = window["before_ns"], window["after_ns"]
        name = f"client-{i}"
        batch = observed.get("rejection_reads")
        if name in reports:
            observations = {} if batch == {} else {name: batch}
            result, findings = rejections.verify({name: clients[name]}, {name: reports[name]},
                                                  observations, lower, upper, requests=requests)
            summary["rejection_reads"] = result
            issues.update(findings)
        elif name in clients or batch != {}:
            issues.add("incomplete_rejection_reads")

    for window in windows:
        if (not isinstance(window, dict) or None in waits or None in reads
                or window.get("waits") != waits or window.get("reads") != reads):
            issues.add("incomplete_recovery_barrier")
    return summaries


def verify(launch, reports, evidence, directory=None):
    plan = launch["plan"]
    schedule = launch["schedule"]
    start = launch["start_unix_us"]
    audit = launch["publication_audit"]
    tail = audit["tail_seconds"]
    machines = [host["machine"] for host in launch["hosts"]]
    hosts = len(machines)
    if (type(audit["version"]) is not int or audit["version"] not in (1, 2, 3, 4) or not unsigned(tail, 86400) or not tail
            or hosts != len(launch["endpoints"]) or len(set(machines)) != hosts
            or len(launch["roles_before"]) != hosts or len(evidence) != hosts
            or any(not re.fullmatch("[a-f0-9]{64}", digest) for digest in
                   [*machines, audit["decoder_sha256"], launch["cluster_sha256"]])):
        raise ValueError("incomplete publication deployment")
    validate_plan(plan, launch["cluster_id"], launch["endpoints"])
    clients = {f"client-{i}": dict(manifest=member, schedule=partition(schedule, plan, i, start))
               for i, member in enumerate(plan["members"])}
    runs = dict.fromkeys(clients, schedule["mutation_run"])
    if reports.keys() - clients.keys():
        raise ValueError("unexpected client report")
    issues = set()
    available = {}
    for name, config in clients.items():
        report = reports.get(name)
        if not report:
            issues.add("missing_client_report")
            continue
        if not isinstance(report, dict) or not isinstance(report.get("mutations"), list):
            issues.add("invalid_client_evidence")
            continue
        available[name] = report
        try:
            validate_report(reports[name], config["manifest"], config["schedule"], launch["tolerance_us"])
        except (ValueError, KeyError, TypeError):
            issues.add("invalid_client_evidence")

    routes = preflight(launch, runs)
    histories = {}
    watermarks = []
    gaps = 0
    for number, replica in enumerate(evidence, 1):
        if replica is None:
            issues.add("missing_replica")
            watermarks.append(None)
            continue
        if (replica["number"] != number or replica["machine"] != machines[number-1]
                or replica["cluster_sha256"] != launch["cluster_sha256"]
                or replica["decoder_sha256"] != audit["decoder_sha256"]):
            raise ValueError(f"wrong replica identity on node {number}")
        local_tail = None if audit["version"] in (3, 4) else tail
        opening, closing, commands, count, missing, findings = read_history(replica["rows"], runs, local_tail)
        issues.update(findings)
        if replica["errors"] != []:
            issues.add("replica_collection_error")
        if opening != audit["openings"][number-1]:
            issues.add("replica_opening_changed")
        if not closing:
            issues.add("missing_replica_boundary")
        else:
            if closing.get("format_version") != opening["format_version"] or len(closing["heads"]) != len(routes):
                raise ValueError("invalid replica boundary")
            if closing["roles"] != opening["roles"]:
                issues.add("cluster_process_changed")
            if closing["routing"] != opening["routing"]:
                issues.add("routing_changed")
        histories[number] = opening, closing, commands
        watermarks.append(count)
        gaps += missing

    # Compare by position, never by poll order. Independent readers can
    # observe different batches of advances and interleave PGs differently.
    seen = {}
    copies = {}
    for number, (_, _, commands) in histories.items():
        for identity, rows in commands.items():
            variants = seen.setdefault(identity, [])
            for row in rows:
                if row not in variants:
                    variants.append(row)
            if len(variants) > 1:
                issues.add("conflicting_command")
            copies.setdefault(identity, set()).add(number)
    for (epoch, pg, _), nodes in copies.items():
        route = routes[pg]
        if epoch != route["epoch"] or nodes != set(route["actors"]):
            issues.add("wrong_command_replicas")
    for pg, route in enumerate(routes):
        heads = [end["heads"][pg] for n, (_, end, _) in histories.items() if end and n in route["actors"]]
        if any(h["epoch"] != route["epoch"] or h != heads[0] for h in heads):
            issues.add("replica_watermark_mismatch")

    complete_history = not (issues or gaps)
    # All launch partitions remain required in the replica boundaries.
    # Only surviving reports can establish individual HTTP outcomes.
    known = {name: clients[name] for name in available}
    puts, deletes, findings = audit_attempts(known, available, seen, 2)
    issues.update(findings)
    extra = {}
    if audit["version"] in (2, 3, 4):
        clocks = deadline.replay(launch, directory, evidence, issues) if audit["version"] in (3, 4) else None
        extra["recovery"] = verify_recovery(histories, evidence, tail, clients, available, issues, clocks, directory)
    if "reclaim_history" in audit:
        try:
            if (audit["version"] != 4 or type(audit["reclaim_history"]) is not int
                    or audit["reclaim_history"] != 1 or not complete_history):
                raise ValueError("incomplete or conflicting reclaim evidence")
            extra["reclaims"] = reclaims.reconcile(launch, routes, evidence)
        except (KeyError, ValueError, IndexError, TypeError):
            issues.add("invalid_reclaim_history")
    elif any("reclaims" in h or "live" in h for opening in audit["openings"] for h in opening["heads"]):
        issues.add("unexpected_reclaim_history")
    return dict(**extra, commands=len(seen), copies=sum(map(len, copies.values())), puts=puts, deletes=deletes,
                watermarks=watermarks, gaps=gaps, tail_seconds=tail, issues=sorted(issues))


def replay(directory):
    def read(name):
        return json.loads((directory / f"{name}.json").read_text())

    launch = read("launch")
    reports = {}
    late = False
    for i in range(len(launch["plan"]["members"])):
        name = f"client-{i}"
        try:
            client = read(name)
            reports[name] = client["report"]
            late |= client.get("late") is True
        except (OSError, ValueError, KeyError, TypeError):
            reports[name] = None
    replicas = []
    for i in range(len(launch["hosts"])):
        try:
            replicas.append(read(f"replica-{i}"))
        except (OSError, ValueError):
            replicas.append(None)
    result = verify(launch, reports, replicas, directory)
    if late:
        result["issues"] = sorted([*result["issues"], "late_client_report"])
    return result


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 scripts/_workload_replicas.py RUN_DIRECTORY")
    try:
        result = replay(Path(sys.argv[1]))
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
        sys.exit(f"invalid replica evidence: {exc}")
    print(json.dumps(result, sort_keys=True))
    sys.exit(int(bool(result["issues"])))
