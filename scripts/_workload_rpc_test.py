# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import unittest

from _workload import DEPTH, join, parse_metrics
from _workload_rpc import CLASSES, COUNTERS, REGISTRATIONS, pools, summarize_pool, summary_lines


def scrape(tick, pool_id=1, pressure=0):
    labels = f'node_id="7",pool_id="{pool_id}"'
    lines = [f"{DEPTH} 0", "storage_rpc_pool_count 1", f"{REGISTRATIONS} {pool_id}"]
    base = dict(limit=8, shared_limit=6, lease_limit=5, broad_lease_limit=4,
                pending_envelope_limit=3, start_write_floor=1, active=pressure + 1,
                shared_active=1, lease_active=1, pending_envelope_active=0)
    for key, value in base.items():
        lines.append(f"storage_rpc_pool_{key}{{{labels}}} {value}")
    limits = dict(control=8, completion=7, start_write=6 - pressure, list=3, broad_lease=4, shard_lease=5)
    for name in CLASSES:
        active = pressure if name == "completion" else int(name == "shard_lease")
        row = {k + "_total": 0 for k in COUNTERS}
        row.update(limit=limits.get(name, 6),
                   active=active, waiting=0, budget_us=250000, admitted_total=tick + 1,
                   finished_total=tick + 1 - active, hold_us_total=tick * 9, admission_us_total=tick * 3)
        if name == "list" and tick >= 2:
            row.update(timeout_shared_limit_total=1, timeout_us_total=250001)
        for key, value in row.items():
            lines.append(f'storage_rpc_pool_{key}{{{labels},class="{name}"}} {value}')
    return {"server": {"identity": "1:1"}, "metrics": parse_metrics("\n".join(lines)),
            "mono_us": tick * 50000, "unix_us": tick * 50000, "uncertainty_us": 100}


def analyze(rows):
    return join({"elapsed_us": 200000, "phases": [], "config": {"phases": []},
                 "timeline": {"interval_ms": 100, "start_unix_us": 0, "end_unix_us": 200000,
                              "bins": [{"operations": {}} for _ in range(2)]}}, rows)


class RpcAdmission(unittest.TestCase):
    def test_feedback_changes_are_gauges_and_boundary_deltas_are_excluded(self):
        rows = [scrape(t, pressure=int(t == 2)) for t in range(5)]
        result = analyze(rows)
        self.assertFalse(result["issues"])
        pool, = result["storage_rpc"]["pools"]
        self.assertEqual((pool["node_id"], pool["pool_id"], pool["peak_lease_active"]), (7, 1, 1))
        write = pool["classes"]["start_write"]
        self.assertEqual((write["min_limit"], write["max_limit"]), (5, 6))
        self.assertEqual((write["admitted"], write["admission_us"], write["hold_us"]), (2, 6, 18))
        listing = pool["classes"]["list"]
        self.assertEqual((listing["timeouts"], listing["timeout_shared_limit"], listing["timeout_us"]),
                         (1, 1, 250001))
        self.assertIn("storage_rpc 7 1 start_write 5 6 0 0 2 0 6 2 18 0 0",
                      summary_lines(result["storage_rpc"]))

    def test_replacement_missing_series_and_reset_are_inconclusive(self):
        rows = [scrape(t) for t in range(5)]
        rows[2:] = [scrape(t, pool_id=2) for t in range(2, 5)]
        self.assertIn("rpc_pool_changed", analyze(rows)["issues"])
        rows = [scrape(t) for t in range(5)]
        key = 'storage_rpc_pool_hold_us_total{node_id="7",pool_id="1",class="read"}'
        del rows[2]["metrics"][key]
        self.assertIn("incomplete_rpc_pool_samples", analyze(rows)["issues"])
        rows[2]["metrics"][key] = 0
        result = analyze(rows)
        self.assertIn("counter_reset", result["issues"])
        self.assertIn("incomplete_rpc_window", result["issues"])

    def test_independent_pools_for_one_node_and_a_missing_pool(self):
        rows = [scrape(t) for t in range(5)]
        for t, row in enumerate(rows):
            row["metrics"].update(scrape(t, pool_id=2, pressure=int(t == 1))["metrics"])
            row["metrics"]["storage_rpc_pool_count"] = 2
        first, second = analyze(rows)["storage_rpc"]["pools"]
        self.assertEqual(first["classes"]["start_write"]["min_limit"], 6)
        self.assertEqual(second["classes"]["start_write"]["min_limit"], 5)
        rows[2]["metrics"]["storage_rpc_pool_count"] = 3
        self.assertIn("incomplete_rpc_pool_samples", analyze(rows)["issues"])

    def test_mid_window_restart_cannot_reuse_numeric_pool_identity(self):
        rows = [scrape(t) for t in range(5)]
        for row in rows[2:]:
            row["server"]["identity"] = "1:2"
        result = analyze(rows)
        self.assertIn("restart", result["issues"])
        self.assertEqual(result["storage_rpc"], {"issue": "incomplete_rpc_window"})

    def test_occupancy_and_limits_must_reconcile(self):
        rows = [scrape(t) for t in range(5)]
        rows[2]["metrics"]['storage_rpc_pool_limit{node_id="7",pool_id="1",class="start_write"}'] = 4
        self.assertIn("inconsistent_rpc_occupancy", analyze(rows)["issues"])
        rows[2] = scrape(2)
        rows[2]["metrics"]['storage_rpc_pool_limit{node_id="7",pool_id="1"}'] = 16
        self.assertIn("rpc_limit_changed", analyze(rows)["issues"])

    def test_registration_between_identical_snapshots_invalidates_window(self):
        for live in (True, False):
            with self.subTest(live=live):
                rows = [scrape(t) for t in range(5)]
                if not live:
                    for row in rows:
                        row["metrics"] = {DEPTH: 0, "storage_rpc_pool_count": 0, REGISTRATIONS: 0}
                rows[-1]["metrics"][REGISTRATIONS] += 1
                self.assertFalse(analyze(rows)["issues"])
                for row in rows[2:4]:
                    row["metrics"][REGISTRATIONS] += 1
                self.assertIn("rpc_pool_registration_changed", analyze(rows)["issues"])

    def test_missing_registration_counter_invalidates_window(self):
        rows = [scrape(t) for t in range(5)]
        for row in rows:
            del row["metrics"][REGISTRATIONS]
        self.assertIn("incomplete_rpc_pool_samples", analyze(rows)["issues"])

    @staticmethod
    def occupancy(leases=0, pending=0, **active):
        sample = pools(scrape(12)["metrics"])[("7", "1")]
        sample["shard_lease"].update(active=leases, finished_total=13 - leases)
        for name, count in active.items():
            sample[name].update(active=count, finished_total=13 - count)
        pressure = sample["completion"]["active"] + sample["progress"]["active"]
        sample["start_write"]["limit"] = max(1, 6 - pressure)
        total = leases + sum(active.values())
        shared = total - sample["control"]["active"] - sample["completion"]["active"]
        sample[None].update(active=total, shared_active=shared, lease_active=leases,
                            pending_envelope_active=pending)
        return summarize_pool([sample])

    def test_capacity_bounds_even_when_counts_balance(self):
        for counts in (dict(pending=1), dict(pending=4, completion=4), dict(leases=6),
                       dict(leases=1, read=6), dict(control=5, completion=4),
                       dict(list=4), dict(completion=8)):
            with self.subTest(counts=counts):
                self.assertEqual(self.occupancy(**counts), {"issue": "inconsistent_rpc_occupancy"})

    def test_lease_sessions_reconcile_and_keep_separate_timeout_counts(self):
        rows = [scrape(t) for t in range(5)]
        key = 'storage_rpc_pool_timeout_class_limit_total{node_id="7",pool_id="1",class="broad_lease"}'
        for row in rows[2:]:
            row["metrics"][key] = 3
        result = analyze(rows)
        self.assertFalse(result["issues"])
        classes = result["storage_rpc"]["pools"][0]["classes"]
        self.assertEqual(classes["broad_lease"]["timeouts"], 3)
        self.assertEqual(classes["shard_lease"]["timeouts"], 0)
        self.assertEqual(classes["shard_lease"]["peak_active"], 1)
        del rows[2]["metrics"][key]
        self.assertIn("incomplete_rpc_pool_samples", analyze(rows)["issues"])

    def test_lease_breakdown_must_match_pool(self):
        for name, field, value in (("broad_lease", "limit", 5), ("shard_lease", "limit", 4),
                                   ("shard_lease", "active", 0)):
            with self.subTest(name=name, field=field):
                sample = pools(scrape(12)["metrics"])[("7", "1")]
                sample[name][field] = value
                if field == "active":
                    sample[name]["finished_total"] = sample[name]["admitted_total"]
                self.assertEqual(summarize_pool([sample]), {"issue": "inconsistent_rpc_occupancy"})

    def test_existing_writes_can_exceed_reduced_cap(self):
        result = self.occupancy(leases=1, start_write=5, completion=2, pending=2)
        writes = result["classes"]["start_write"]
        self.assertEqual((writes["peak_active"], writes["min_limit"]), (5, 4))
        self.assertNotIn("issue", self.occupancy(leases=5))

    def test_standalone_and_old_servers_do_not_imply_zero_contention(self):
        for metrics, reason in (
            ({}, "no_rpc_instrumentation"),
            ({"storage_rpc_pool_count": 0, REGISTRATIONS: 0}, "no_live_rpc_pools"),
        ):
            rows = [dict(scrape(t), metrics={DEPTH: 0, **metrics}) for t in range(5)]
            result = analyze(rows)
            self.assertFalse(result["issues"])
            self.assertEqual(result["storage_rpc"], {"unavailable": reason})
