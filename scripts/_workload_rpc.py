# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Per-pool storage RPC client admission in local debug scrapes."""

import re

REGISTRATIONS = "storage_rpc_pool_registration_total"
POOL_COUNT = "storage_rpc_pool_count"
METRIC = re.compile(r'storage_rpc_pool_([a-z_]+)\{node_id="(\d+)",pool_id="(\d+)"(?:,class="([a-z_]+)")?\}')
CLASSES = ("control", "completion", "progress", "start_write", "read", "list", "broad_lease", "shard_lease")
LIMITS = ("limit", "shared_limit", "lease_limit", "broad_lease_limit", "pending_envelope_limit", "start_write_floor")
OCCUPANCY = ("active", "shared_active", "lease_active", "pending_envelope_active")
TIMEOUTS = ("timeout_pool_limit", "timeout_shared_limit", "timeout_class_limit",
            "timeout_envelope_limit", "timeout_deadline")
COUNTERS = ("admitted", "waited", "admission_us", "finished", "hold_us", "timeout_us", *TIMEOUTS)


def gauge(key):
    return key.startswith("storage_rpc_pool_") and not key.partition("{")[0].endswith("_total")


def pools(metrics):
    result = {}
    for key, value in metrics.items():
        if match := METRIC.fullmatch(key):
            field, node, pool, name = match.groups()
            entry = result.setdefault((node, pool), {})
            entry.setdefault(name, {})[field] = value
    return result


def summarize_pool(samples):
    """A pool scrape is coherent. Outstanding permits may span either boundary."""
    base = [s[None] for s in samples]
    result = {k: base[0][k] for k in LIMITS}
    if any(s[k] != result[k] for s in base for k in LIMITS):
        return {"issue": "rpc_limit_changed"}
    for k in OCCUPANCY:
        result["peak_" + k] = max(s[k] for s in base)
    for s in samples:
        state = s[None]
        shared = state["lease_active"] + sum(s[k]["active"] for k in ("progress", "start_write", "read", "list"))
        pressure = s["completion"]["active"] + s["progress"]["active"]
        cap = max(state["start_write_floor"], state["shared_limit"] - pressure)
        if (not 0 <= state["active"] <= state["limit"]
                or not 0 <= shared <= state["shared_limit"]
                or not 0 <= state["lease_active"] <= state["lease_limit"]
                or state["lease_active"] != s["broad_lease"]["active"] + s["shard_lease"]["active"]
                or state["broad_lease_limit"] != s["broad_lease"]["limit"]
                or state["lease_limit"] != s["shard_lease"]["limit"]
                or not 0 <= state["pending_envelope_active"] <= min(
                    state["pending_envelope_limit"], s["completion"]["active"])
                or state["shared_active"] != shared
                or state["active"] != shared + s["control"]["active"] + s["completion"]["active"]
                or s["start_write"]["limit"] != cap):
            return {"issue": "inconsistent_rpc_occupancy"}
    result["classes"] = {}
    for name in CLASSES:
        rows = [s[name] for s in samples]
        limits = [r["limit"] for r in rows]
        budget = rows[0]["budget_us"]
        if (any(r["budget_us"] != budget for r in rows)
                or (name != "start_write" and min(limits) != max(limits))):
            return {"issue": "rpc_limit_changed"}
        required = {k + "_total" for k in COUNTERS}
        for r in rows:
            if not required <= r.keys():
                return {"issue": "incomplete_rpc_pool_samples"}
            # Existing writes retain their permits when pressure lowers the cap.
            if (r["active"] < 0 or (name != "start_write" and r["active"] > r["limit"])
                    or r["admitted_total"] - r["finished_total"] != r["active"]):
                return {"issue": "inconsistent_rpc_occupancy"}
        # annotate rejects a reset anywhere inside the window.
        counts = {k: rows[-1][k + "_total"] - rows[0][k + "_total"] for k in COUNTERS}
        counts["timeouts"] = sum(counts[k] for k in TIMEOUTS)
        result["classes"][name] = dict(counts, min_limit=min(limits), max_limit=max(limits),
                                       budget_us=budget, peak_active=max(r["active"] for r in rows),
                                       peak_waiting=max(r["waiting"] for r in rows))
    return result


def summarize(samples, admission):
    if not any(k.startswith("storage_rpc_pool_") for s in samples for k in s["metrics"]):
        return {"unavailable": "no_rpc_instrumentation"}
    if "issue" in admission:
        return {"issue": "incomplete_rpc_window"}
    rows = [s["metrics"] for s in samples
            if admission["first_offset_us"] <= s["offset_us"] <= admission["last_offset_us"]]
    data = [pools(m) for m in rows]
    if any(len(d) != m.get(POOL_COUNT) or REGISTRATIONS not in m
           or any(int(pool) > m[REGISTRATIONS] for _, pool in d)
           for d, m in zip(data, rows)):
        return {"issue": "incomplete_rpc_pool_samples"}
    if any(d.keys() != data[0].keys() for d in data):
        return {"issue": "rpc_pool_changed"}
    # A weakly registered pool can come and go entirely between scrapes.
    if any(m[REGISTRATIONS] != rows[0][REGISTRATIONS] for m in rows):
        return {"issue": "rpc_pool_registration_changed"}
    if not data[0]:
        return {"unavailable": "no_live_rpc_pools"}
    results = []
    for node, pool in sorted(data[0]):
        try:
            item = summarize_pool([d[node, pool] for d in data])
        except KeyError:
            return {"issue": "incomplete_rpc_pool_samples"}
        if "issue" in item:
            return dict(item, node_id=int(node), pool_id=int(pool))
        results.append(dict(item, node_id=int(node), pool_id=int(pool)))
    return {"pools": results}


def summary_lines(result):
    if "unavailable" in result:
        return ["storage_rpc " + result["unavailable"]]
    if "issue" in result:
        return ["storage_rpc " + result["issue"]]
    lines = ["storage_rpc node pool class min_limit max_limit peak_active peak_waiting "
             "admitted waited admission_us finished hold_us timeouts timeout_us"]
    fields = ("min_limit", "max_limit", "peak_active", "peak_waiting", "admitted", "waited",
              "admission_us", "finished", "hold_us", "timeouts", "timeout_us")
    for pool in result["pools"]:
        for name, row in pool["classes"].items():
            values = " ".join(str(row[field]) for field in fields)
            lines.append(f"storage_rpc {pool['node_id']} {pool['pool_id']} {name} {values}")
    return lines
