# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Conservative cross-host intervals for replicated workload recovery."""

import json

NS = 10**9
SCALE = 10**6
POLICY = dict(relative_ppm=1100, max_round_trip_ns=20_000_000)


def stamp(value):
    if type(value) is not int or not 0 <= value < 2**64:
        raise ValueError("invalid monotonic timestamp")
    return value


def bounds(anchor, local, ppm=POLICY["relative_ppm"]):
    """Map a remote event forward from a bracketed monotonic reading."""
    delta = stamp(local) - stamp(anchor["remote_ns"])
    send, receipt = stamp(anchor["send_ns"]), stamp(anchor["receipt_ns"])
    if delta < 0 or not 0 <= receipt - send <= POLICY["max_round_trip_ns"]:
        raise ValueError("unbounded clock exchange")
    drift = (delta * ppm + SCALE - 1) // SCALE
    return send + delta - drift, receipt + delta + drift


def window(anchor, exits, tail, budget, ppm=POLICY["relative_ppm"]):
    # Invert both inequalities with outward rounding. This only uses
    # information available before sending the recovery command.
    earliest = max(high for _, high in exits) + tail * NS
    latest = max(low for low, _ in exits) + (tail + budget) * NS
    start = (earliest - anchor["send_ns"]) * SCALE
    finish = (latest - anchor["receipt_ns"]) * SCALE
    return dict(tail_ns=anchor["remote_ns"] - (-start // (SCALE - ppm)),
                deadline_ns=anchor["remote_ns"] + finish // (SCALE + ppm))


def classify(exits, start, finish, tail, budget):
    low = max(lo for lo, _ in exits) + tail * NS
    high = max(hi for _, hi in exits) + tail * NS
    if finish[0] > high + budget * NS:
        return "timeout"
    if start[1] < low:
        return "early"
    if start[0] < high or finish[1] > low + budget * NS:
        return "uncertain"
    return "idle"


def derive(launch, events):
    audit = launch["publication_audit"]
    before = audit["before"]
    hosts = launch["hosts"]
    if (audit["policy"] != POLICY or len(before) != len(hosts)
            or len(events) != len(launch["plan"]["members"]) or not 0 < len(events) <= len(hosts)):
        raise ValueError("incomplete clock or exit records")
    for anchor, host in zip(before, hosts, strict=True):
        if anchor["machine"] != host["machine"]:
            raise ValueError("wrong clock host")
        bounds(anchor, anchor["remote_ns"])
    exits = []
    for i, event in enumerate(events):
        anchor = before[i]
        if (event["machine"] != anchor["machine"] or event["run"] != launch["schedule"]["mutation_run"]
                or event["client"] != f"client-{i}" or type(event["status"]) is not int
                or event["phase"] != "exit"):
            raise ValueError("wrong generator exit")
        interval = bounds(anchor, event["exited_ns"])
        if (interval[0] > stamp(event["receipt_ns"])
                or event["receipt_ns"] < max(a["receipt_ns"] for a in before)):
            raise ValueError("impossible generator exit")
        exits.append(interval)
    return exits, [window(a, exits, audit["tail_seconds"], audit["recovery_timeout"]) for a in before]


def read(directory, name):
    return json.loads((directory / f"{name}.json").read_text())


def check_execution(launch, anchor, event, report):
    """Bound the latest possible start from the generator's own elapsed time."""
    audit = launch["publication_audit"]
    scheduled = stamp(launch["start_unix_us"])
    tolerance = stamp(launch["tolerance_us"])
    if not 1_000 <= tolerance <= 1_000_000:
        raise ValueError("invalid launch tolerance")
    timeline = report["timeline"]
    elapsed = stamp(report["elapsed_us"]) * 1000
    earliest = max(scheduled - tolerance,
                   stamp(timeline["start_unix_us"]) - stamp(timeline["start_uncertainty_us"]))
    # The coordinator chose the wall-clock launch time after all opening
    # exchanges. For version 3 only the CLI minimum lead is known.
    base = max(a["receipt_ns"] for a in audit["before"])
    lead = NS
    if audit["version"] == 4:
        pair = audit["launch_clock"]
        lead = stamp(pair["lead_seconds"]) * NS
        if (not NS <= lead <= 240 * NS or stamp(pair["unix_us"]) * 1000 + lead != scheduled * 1000
                or not base <= stamp(pair["before_ns"]) <= stamp(pair["after_ns"])
                or pair["after_ns"] - pair["before_ns"] > POLICY["max_round_trip_ns"]):
            raise ValueError("invalid launch clock")
        base = pair["before_ns"]
    elif "launch_clock" in audit:
        raise ValueError("unexpected launch clock")
    # Allow the generator's wall clock to be ahead by the launch skew
    # tolerance. Subtract the measured duration on the local monotonic
    # clock before mapping the possible start to the coordinator.
    earliest_ns = base + lead + (earliest - scheduled - tolerance) * 1000
    latest_ns = bounds(anchor, event["exited_ns"] - elapsed)[1]
    if latest_ns < earliest_ns:
        raise ValueError("generator exit precedes workload completion")


def event_bounds(before, after, local):
    """Intersect mappings from both bracketing exchanges for replay."""
    low, high = bounds(before, local)
    delta = after["remote_ns"] - local
    drift = (delta * POLICY["relative_ppm"] + SCALE - 1) // SCALE
    low = max(low, after["send_ns"] - delta - drift)
    high = min(high, after["receipt_ns"] - delta + drift)
    if delta < 0 or low > high:
        raise ValueError("inconsistent event clocks")
    return low, high


def valid_barriers(clocks, evidence, version):
    """Find a feasible ordering for both barriers across all hosts."""
    try:
        recovered = max(timing["ack_ns"] for _, _, timing in clocks)
        verified = 0
        confirmations = []
        for (anchor, _, timing), replica in zip(clocks, evidence, strict=True):
            obs = replica["observations"]
            window = obs["read_window"]
            after = timing["after"]
            read_start = event_bounds(anchor, after, window["before_ns"])
            read_finish = event_bounds(anchor, after, window["after_ns"])
            confirmation = event_bounds(anchor, after, obs["recovery"]["confirmation"]["before_ns"])
            if timing["completed_ns"] > window["before_ns"] or read_start[1] < recovered:
                return False
            # With no receipt timestamp, the earliest possible completion
            # still follows the first barrier by the local read duration.
            duration = window["after_ns"] - window["before_ns"]
            minimum = duration * (SCALE - POLICY["relative_ppm"]) // SCALE
            earliest_finish = max(read_finish[0], recovered + minimum)
            if version == 4:
                send = stamp(timing["verify_send_ns"])
                ack = stamp(timing["verify_ack_ns"])
                confirm = stamp(timing["confirm_send_ns"])
                if (not recovered <= send <= read_start[1]
                        or not max(earliest_finish, send + minimum) <= ack <= confirm
                        or confirm > confirmation[1]):
                    return False
                earliest_finish = ack
                confirmations.append(confirm)
            else:
                if {"verify_send_ns", "verify_ack_ns", "confirm_send_ns"} & timing.keys():
                    return False
                confirmations.append(confirmation[1])
            verified = max(verified, earliest_finish)
        return verified <= min(confirmations)
    except (KeyError, TypeError, ValueError):
        return False


def replay(launch, directory, evidence, issues):
    """Check all exchanges and message order independently of the live calculation."""
    audit = launch["publication_audit"]
    try:
        events = [read(directory, f"exit-{i}") for i in range(len(launch["plan"]["members"]))]
        exits, windows = derive(launch, events)
        receipts = []
        for i, event in enumerate(events):
            client = read(directory, f"client-{i}")
            receipt = stamp(client["receipt_ns"])
            if (event["receipt_ns"] > receipt or type(client["status"]) is not int
                    or client["status"] != event["status"]
                    or evidence[i]["observations"]["exit"] != {k: v for k, v in event.items() if k != "receipt_ns"}):
                raise ValueError
            check_execution(launch, audit["before"][i], event, client["report"])
            receipts.append(receipt)
    except (KeyError, IndexError, TypeError, ValueError, OSError):
        issues.add("invalid_generator_timing")
        return [None] * len(evidence)
    result = []
    for i, replica in enumerate(evidence):
        try:
            before = audit["before"][i]
            timing = read(directory, f"timing-{i}")
            after = timing["after"]
            obs = replica["observations"]
            low, high = bounds(before, after["remote_ns"])
            bounds(after, after["remote_ns"])
            received = stamp(obs["received_ns"])
            send, ack = stamp(timing["send_ns"]), stamp(timing["ack_ns"])
            receipt_bounds = bounds(before, received)
            completed = stamp(timing["completed_ns"])
            if (not received <= stamp(obs["recovery"]["start_ns"]) <= completed
                    or not completed < stamp(obs["recorded_ns"]) <= after["remote_ns"]):
                raise ValueError
            if (after["machine"] != before["machine"] or after["boot"] != before["boot"]
                    or after["send_ns"] > high or after["receipt_ns"] < low
                    or not max(receipts) <= send <= ack <= after["send_ns"]
                    or receipt_bounds[1] < send or receipt_bounds[0] > ack
                    or (i < len(events) and events[i]["exited_ns"] > received)
                    or obs["window"] != windows[i] or timing["window"] != windows[i]
                    or timing["run"] != launch["schedule"]["mutation_run"]
                    or (i >= len(events) and obs["exit"] is not None)):
                raise ValueError
            result.append((before, exits, timing))
        except (KeyError, IndexError, TypeError, ValueError, OSError):
            issues.add("invalid_replica_timing")
            result.append(None)
    if None not in result and not valid_barriers(result, evidence, audit["version"]):
        issues.add("invalid_recovery_barrier")
    return result
