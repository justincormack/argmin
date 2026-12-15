# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Transfer authority during lease-loss recovery, with explicit clock recovery."""

import json
import subprocess
import time

from _history_authority import (VOTERS, authority, clock_refusal, established_clock, fields, local_env,
                                raft_leader, serving)

TRANSFER = "control-plane-transfer-raft-leadership"
RECOVER = "control-plane-reestablish-authority-clock"


def ready(sample, original, epoch):
    return (original and authority(sample) == original and serving(sample, False, expired=True)
            and int(sample["routes"]["0"]["epoch"]) > epoch
            and all(r["primary"] != "0" for r in sample["routes"].values()))


def elected(sample, original):
    leader = raft_leader(sample)
    if (leader and leader != original["leader"]
            and int(sample["voters"][leader]["current_raft_term"]) > int(original["term"])):
        return leader
    return None


def fenced(sample, leader):
    clock = sample["voters"][leader]
    term = clock["current_raft_term"]
    refusal = ("authority clock was established for Raft term "
               f"None, not current local leadership term {term}")
    return (clock.get("established") == "false"
            and clock.get("bound_raft_term") == "-"
            and clock.get("blocked_reason") == "Some(RaftLeadershipChanged)"
            and not sample["routes"] and (sample["diagnostic"] or "").strip().endswith(refusal))


def leadership_error(samples):
    # Voters are polled sequentially. A partial view can still prove that two
    # voters claimed the same term or that a serving leader lost committed time.
    leaders = {}
    last_term = high_water = 0
    for sample in samples:
        for voter, clock in sample["voters"].items():
            is_serving = clock.get("local_raft_authority_serving") == "true"
            if clock.get("local_raft_authority_leader") != "true":
                if is_serving:
                    return f"non-leader {voter} reported serving authority"
                continue
            if not clock.get("current_raft_term", "").isdecimal():
                return f"missing Raft term for leader {voter}"
            term = int(clock["current_raft_term"])
            if leaders.setdefault(term, voter) != voter:
                return f"conflicting Raft leaders {leaders[term]} and {voter} in term {term}"
            if not is_serving:
                continue
            if term < last_term:
                return f"serving Raft term regressed from {last_term} to {term}"
            value = clock.get("committed_timestamp_high_water_ms", "")
            if not value.isdecimal():
                return f"missing committed timestamp for serving leader {voter} in term {term}"
            current = int(value)
            if current < high_water:
                return (f"leader {voter} in term {term} regressed committed timestamp "
                        f"from {high_water} to {current}")
            last_term, high_water = term, current
    return None


def election_error(pending, polls, original, leader):
    error = leadership_error([pending, *polls])
    if error:
        return error
    for sample in polls:
        # The transfer may still be queued. Only the established predecessor
        # can account for a successful map before clock reestablishment.
        if sample["routes"] and authority(sample) != original:
            return "runtime map served without the original authority during election"
        for voter, clock in sample["voters"].items():
            if (clock.get("local_raft_authority_leader") == "true"
                    and clock.get("established") == "true"
                    and (voter != original["leader"] or clock.get("current_raft_term") != original["term"]
                         or clock.get("generation") != original["clock_generation"])):
                return "leader clock established before administrative recovery"
    if not fenced(polls[-1], leader):
        return "no confirmed refusal to serve the new term before intervention"
    return None


def command(root, binary, name, voter, *args):
    socket = root / "sockets" / f"control-plane-{voter}.sock"
    entry = dict(command=name, voter=voter, arguments=args, start_ns=time.monotonic_ns())
    try:
        result = subprocess.run([binary, name, socket, *args], capture_output=True, text=True,
                                env=local_env(), timeout=5)
        entry.update(exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr)
    except subprocess.TimeoutExpired:
        entry.update(exit_code=None, stderr="timeout")
    entry["end_ns"] = time.monotonic_ns()
    return entry


def transfer(directory, binary, before, down, budget, collect, record):
    actions = []
    polls = {"election": [], "clock": []}
    ledger = directory / "interventions.json"
    ledger.write_text("[]")

    def administer(name, voter, *args):
        action = command(directory.parent, binary, name, voter, *args)
        actions.append(action)
        ledger.write_text(json.dumps(actions, indent=2))
        return action

    def observe(stage, full):
        sample = collect(full)
        if stage in polls:
            polls[stage].append(sample)
        return sample

    def wait_for(stage, start, limit, predicate):
        deadline = start + budget[limit] * 1_000_000
        while time.monotonic_ns() < deadline:
            sample = observe(stage, False)
            record(dict(sample, stage=stage))
            if predicate(sample):
                full = observe(stage, True)
                if predicate(full) and full["end_ns"] <= deadline:
                    record(dict(full, stage=stage + "_confirmed"))
                    return full
                record(dict(full, stage=stage))
            time.sleep(0.25)
        return None

    original = authority(before)
    epoch = int(before["routes"].get("0", {}).get("epoch", 0))
    pending = wait_for("expiry", down["start_ns"], "trigger_ms",
                       lambda s: ready(s, original, epoch))
    if not pending:
        return None
    target = next(v for v in VOTERS if v != original["leader"])
    requested = administer(TRANSFER, original["leader"], target)
    if requested["exit_code"] != 0:
        return None
    # OpenRaft queues the transfer. Recover only the observed new leader.
    blocked = wait_for("election", requested["end_ns"], "election_ms",
                       lambda s: elected(s, original))
    if not blocked:
        return None
    leader = elected(blocked, original)
    if election_error(pending, polls["election"], original, leader):
        return None
    recovery = administer(RECOVER, leader)
    if recovery["exit_code"] != 0:
        return None
    confirmed = wait_for("clock", recovery["end_ns"], "confirmation_ms", authority)
    if not confirmed or clock_recovery_error(recovery, blocked, leader, polls["clock"]):
        return None
    return confirmed["at_ns"]


def clock_recovery_error(action, blocked, leader, polls, subsequent=()):
    """Check the admin reply, every poll through confirmation and later observations."""
    prior = blocked["voters"][leader]
    term = prior["current_raft_term"]
    generation = str(int(prior["generation"]) + 1)
    expected = dict(leader=leader, term=term, clock_generation=generation)
    if (action["command"] != RECOVER or action["voter"] != leader or action["arguments"]
            or action["exit_code"] != 0):
        return "invalid administrative clock recovery command"
    reply = fields(action["stdout"])
    if (reply.get("local_raft_authority_leader") != "true"
            or reply.get("local_raft_authority_serving") != "true"
            or established_clock(leader, reply) != expected):
        return "clock recovery reply did not establish the expected authority"
    observations = [*polls, *subsequent]
    error = leadership_error([blocked, {"voters": {leader: reply}}, *observations])
    if error:
        return error
    for index, sample in enumerate(observations):
        # Peering can withhold a map even when the clock is healthy. A clock
        # refusal contradicts recovery independently of the voter status RPCs.
        if clock_refusal(sample):
            reason = sample.get("diagnostic") or sample["runtime_map_error"]
            return f"runtime map refused after clock recovery at {sample['at_ns']}: {reason.strip()}"
        # Before the final poll, an incomplete voter view can be retried. It
        # cannot justify serving a map or erase a leader's explicit fence.
        if sample["routes"] or index >= len(polls) - 1:
            if authority(sample) != expected:
                return f"recovered authority unconfirmed at {sample['at_ns']}"
        else:
            for voter, clock in sample["voters"].items():
                if (clock.get("local_raft_authority_leader") == "true"
                        and established_clock(voter, clock) != expected):
                    return f"leader clock contradicts recovery at {sample['at_ns']}"
    return None


def check_routes(pending, closed, probe, issues):
    old = pending["routes"]["7"]
    new = closed["routes"].get("7")
    if not (new and old["primary"] == new["primary"] and int(new["epoch"]) > int(old["epoch"])
            and probe == dict(pg=7, primary=int(new["primary"]), current_epoch=int(new["epoch"]),
                              previous_epoch=int(old["epoch"]), current_backfill_count=0,
                              previous_error="StaleShardLocation")):
        issues.append("current control route or previous epoch rejection unconfirmed")
    latest = max(int(n["lease_deadline_ms"]) for v, n in pending["nodes"].items() if v != "0")
    deadlines = [closed["nodes"].get(v, {}).get("lease_deadline_ms", "") for v in ("1", "2", "3")]
    if not all(value.isdecimal() and int(value) > latest for value in deadlines):
        issues.append("surviving storage leases did not advance past predecessor deadlines")


def assess(snapshots, samples, scenario, run, issues, first_activation):
    """Separate evidence of activation, clock recovery and subsequent convergence."""
    before, down, outage = [snapshots[p] for p in ("before", "down", "outage")]
    closed = snapshots["quiet_end"]
    budget = scenario["budget"]
    original = authority(before)
    report = dict(transfer_observed=False, fence_observed=False, clock_confirmed=False,
                  route_probe=run.get("route_probe"), post_confirmation_observation_ms=None)
    # Include the entire client pause. This is a gap between scheduled
    # attempts, not an estimate of how long S3 was unable to serve.
    cuts = run["phase_barriers"]
    report["end_to_end_ms"] = (cuts["validated"]["drained_ns"] - cuts["prepared"]["drained_ns"]) / 1e6
    stages = [s.get("stage") for s in samples]
    actions = run["interventions"] or []
    if not original or not actions or stages.count("expiry_confirmed") != 1:
        issues.append("missing transfer or pre-transfer evidence")
        return report
    i = stages.index("expiry_confirmed")
    pending = samples[i]
    request = actions[0]
    affected = pending["shards"].get(scenario["trial"]["affected"], [])
    first_shard = [item["node"] for item in affected if item["index"] == 0 and item["sha256"]]
    if not (all(s == "expiry" for s in stages[:i])
            and all(authority(s) == original for s in [down, outage, *samples[:i]])
            and first_shard == [0] and ready(pending, original, int(before["routes"]["0"]["epoch"]))
            and outage["end_ns"] <= pending["start_ns"] <= pending["at_ns"]
            <= pending["end_ns"] <= request["start_ns"] <= request["end_ns"]
            and pending["end_ns"] - down["start_ns"] <= budget["trigger_ms"] * 1_000_000
            and request["command"] == TRANSFER and request["voter"] == original["leader"]
            and len(request["arguments"]) == 1 and request["arguments"][0] in VOTERS
            and request["arguments"][0] != original["leader"] and request["exit_code"] == 0):
        issues.append("transfer outside observed lease loss or invalid transfer command")
        return report
    check_routes(pending, closed, report["route_probe"], issues)
    if stages.count("election_confirmed") != 1:
        issues.append("new term not observed")
        return report
    j = stages.index("election_confirmed")
    blocked = samples[j]
    leader = elected(blocked, original)
    if not (leader and j > i and all(s == "election" for s in stages[i + 1:j])
            and request["end_ns"] <= samples[i + 1]["at_ns"]
            and request["end_ns"] <= blocked["start_ns"] <= blocked["at_ns"] <= blocked["end_ns"]
            and blocked["end_ns"] - request["end_ns"] <= budget["election_ms"] * 1_000_000):
        issues.append("new leadership term unconfirmed")
        return report
    clock = blocked["voters"][leader]
    term = clock["current_raft_term"]
    report.update(transfer_observed=True, leader=leader, term=term,
                  blocked_reason=clock.get("blocked_reason"), diagnostic=blocked["diagnostic"])
    error = election_error(pending, samples[i + 1:j + 1], original, leader)
    if error:
        issues.append(error)
        return report
    report["fence_observed"] = True
    error = leadership_error([before, down, outage, *samples[:i + 1]])
    if error:
        issues.append(error)
        return report
    if len(actions) != 2 or stages.count("clock_confirmed") != 1:
        issues.append("missing clock confirmation or unexpected intervention count")
        return report
    k = stages.index("clock_confirmed")
    confirmed = samples[k]
    recovery = actions[1]
    if not (k > j and all(s == "clock" for s in stages[j + 1:k])
            and recovery["end_ns"] <= samples[j + 1]["at_ns"]
            and blocked["end_ns"] <= recovery["start_ns"] <= recovery["end_ns"]
            <= confirmed["start_ns"] <= confirmed["at_ns"] <= confirmed["end_ns"] <= closed["start_ns"]
            and confirmed["end_ns"] - recovery["end_ns"] <= budget["confirmation_ms"] * 1_000_000
            and not any(stages[k + 1:])):
        issues.append("administrative clock recovery or fresh confirmation invalid")
        return report
    subsequent = [*samples[k + 1:], closed, snapshots["after_reads"], snapshots["after_writes"]]
    error = clock_recovery_error(recovery, blocked, leader, samples[j + 1:k + 1], subsequent)
    if error:
        issues.append(error)
        return report
    new = authority(confirmed)
    origin = confirmed["at_ns"]
    activation_ms = None
    if serving(confirmed, True) or (first_activation is not None and first_activation <= origin):
        issues.append("replacement already active at or before clock confirmation")
    elif first_activation is not None:
        activation_ms = (first_activation - origin) / 1e6
    report.update(clock_confirmed=True, authority=new,
                  fence_to_confirmation_ms=(origin - blocked["at_ns"]) / 1e6,
                  transfer_to_confirmation_ms=(origin - request["start_ns"]) / 1e6,
                  post_confirmation_observation_ms=(closed["end_ns"] - origin) / 1e6,
                  post_confirmation_activation_ms=activation_ms)
    return report
