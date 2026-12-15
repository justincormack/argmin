# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Read-only observations of the replicated UAT control plane."""

import os
import re
import subprocess
import time

VOTERS = ("101", "102", "103")
LIVE = [1, 2, 3]
# The certified starting topology is deterministic. Primary choice is dynamic.
INITIAL = [[0, 1, 2], [0, 1, 3], [0, 1, 2], LIVE, [0, 2, 3], [0, 2, 3], LIVE, LIVE]


def clock_refusal(sample):
    if sample.get("runtime_map_error") == "clock_refusal":
        return True
    # Older captures have only ControlPlaneError's display text. Preserve
    # replay of both timestamp guards, including the configured jump budget.
    diagnostic = sample.get("diagnostic") or ""
    return ("authority clock" in diagnostic or "authority wall clock" in diagnostic
            or re.search(r"\bcommitted timestamp [0-9]+ms (?:regressed below|"
                         r"is more than [0-9]+ms ahead of) previous maximum [0-9]+ms\b",
                         diagnostic) is not None)


def fields(line):
    return dict(token.split("=", 1) for token in line.split() if "=" in token)


def local_env():
    env = os.environ.copy()
    env.pop("ARGMIN_CONTROL_PLANE_CLIENT_SOCKET_PATHS", None)
    return env


def observe(root, binary):
    def query(command, voter, env=None):
        socket = root / "sockets" / f"control-plane-{voter}.sock"
        try:
            result = subprocess.run([binary, command, socket], capture_output=True, text=True,
                                    env=env, timeout=5)
        except subprocess.TimeoutExpired:
            return f"{command} timed out on {voter}"
        return result.stdout if not result.returncode else result.stderr

    local = local_env()
    voters = {v: fields(query("control-plane-authority-clock-status", v, local)) for v in VOTERS}
    raw = query("control-plane-runtime-map-diagnostics", "101").split("control_plane_rpc ")[0]
    routes = {}
    nodes = {}
    runtime_map_error = None
    for line in raw.splitlines():
        row = fields(line)
        if line.startswith("runtime_map_error="):
            runtime_map_error = row["runtime_map_error"]
        if line.startswith("pg_id="):
            row["acting_set"] = list(map(int, row["acting_set"].split(",")))
            routes[row["pg_id"]] = row
        if line.startswith("node_id="):
            nodes[row["node_id"]] = row
    return dict(at_ns=time.monotonic_ns(), voters=voters, routes=routes, nodes=nodes,
                runtime_map_error=runtime_map_error, diagnostic=raw if not routes else None)


def raft_leader(sample):
    # Raft can be ready to serve while the local authority clock is fenced.
    voters = sample["voters"]
    leaders = [v for v in VOTERS if voters[v].get("local_raft_authority_leader") == "true"]
    if len(leaders) != 1:
        return None
    leader = leaders[0]
    clock = voters[leader]
    term = clock.get("current_raft_term")
    if not term or not term.isdecimal():
        return None
    for voter in VOTERS:
        expected = "true" if voter == leader else "false"
        if (voters[voter].get("current_raft_term") != term
                or voters[voter].get("local_raft_authority_leader") != expected
                or voters[voter].get("local_raft_authority_serving") != expected):
            return None
    return leader


def authority(sample):
    leader = raft_leader(sample)
    if not leader:
        return None
    return established_clock(leader, sample["voters"][leader])


def established_clock(leader, clock):
    term = clock.get("current_raft_term")
    generation = clock.get("generation")
    if not (term and term.isdecimal() and generation and generation.isdecimal()
            and clock.get("established") == "true"
            and clock.get("bound_raft_term") == term and clock.get("blocked_reason") == "None"):
        return None
    return dict(leader=leader, term=term, clock_generation=generation)


def serving(sample, replaced, expired=False):
    routes = sample["routes"]
    if set(routes) != set(map(str, range(8))) or set(sample["nodes"]) != {"0", "1", "2", "3"}:
        return False
    if len({r["epoch"] for r in routes.values()}) != 1:
        return False
    for pg, r in routes.items():
        owners = LIVE if replaced else INITIAL[int(pg)]
        if (r["state"] != "Active" or r["serving"] != "true"
                or sorted(r["acting_set"]) != owners or int(r["primary"]) not in owners):
            return False
    return all((node["lease_deadline_ms"] == "-") == ((replaced or expired) and name == "0")
               for name, node in sample["nodes"].items())
