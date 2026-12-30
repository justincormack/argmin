# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Replay a fixed-tail multihost publication audit from its private run directory."""

import json
from pathlib import Path
import re
import sys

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
    for row, processes in zip(openings, launch["roles_before"], strict=True):
        roles = {name: data["identity"] for name, data in processes.items()}
        if (set(roles) != {"storage", "frontend", "control"} or row["roles"] != roles
                or any(not re.fullmatch("[1-9][0-9]*:[0-9]+", v) for v in roles.values())
                or row["routing"] != routing or row["runs"] != runs
                or row["boundary"] != "start" or row["format_version"] != 2
                or len(row["heads"]) != len(routes)
                or any(h["pending"] or not valid_position(h) for h in row["heads"])):
            raise ValueError("invalid replica preflight")
    for pg, route in enumerate(routes):
        heads = [openings[n-1]["heads"][pg] for n in route["actors"]]
        if any(h["epoch"] != route["epoch"] or h != heads[0] for h in heads):
            raise ValueError(f"replicas disagree at preflight in PG {pg}")
    return routes


def verify(launch, reports, evidence):
    plan = launch["plan"]
    schedule = launch["schedule"]
    start = launch["start_unix_us"]
    audit = launch["publication_audit"]
    tail = audit["tail_seconds"]
    machines = [host["machine"] for host in launch["hosts"]]
    hosts = len(machines)
    if (audit["version"] != 1 or not unsigned(tail, 86400) or not tail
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
        opening, closing, commands, count, missing, findings = read_history(replica["rows"], runs, tail)
        issues.update(findings)
        if replica["errors"] != []:
            issues.add("replica_collection_error")
        if opening != audit["openings"][number-1]:
            issues.add("replica_opening_changed")
        if not closing:
            issues.add("missing_replica_boundary")
        else:
            if closing.get("format_version") != 2 or len(closing["heads"]) != len(routes):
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

    # All launch partitions remain required in the replica boundaries.
    # Only surviving reports can establish individual HTTP outcomes.
    known = {name: clients[name] for name in available}
    puts, deletes, findings = audit_attempts(known, available, seen, 2)
    issues.update(findings)
    return dict(commands=len(seen), copies=sum(map(len, copies.values())), puts=puts, deletes=deletes,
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
    result = verify(launch, reports, replicas)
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
