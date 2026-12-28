# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from copy import deepcopy
import unittest

from _workload_distributed import (aggregate, assign, check_clocks, clock_sample,
                                   partition, validate_plan, validate_report)


class Distributed(unittest.TestCase):
    def setUp(self):
        self.endpoints = ["http://host1", "http://host2", "http://host3"]
        data = dict(bucket="test", objects=10, object_bytes=1024, seed=42)
        self.members = assign(data, self.endpoints)
        self.plan = dict(cluster_id="test", members=self.members, dataset=data)
        self.schedule = dict(concurrency=5, max_payload_bytes_per_second=100, sample_ms=100,
                             max_seconds=1, phases=[dict(name="load", duration_ms=200, arrivals=5)])
        self.configs = [partition(self.schedule, self.plan, i, 2000) for i in range(3)]

    def test_partition_remainders_and_replay(self):
        validate_plan(self.plan, "test", self.endpoints)
        self.assertEqual([m["dataset"]["objects"] for m in self.members], [4, 3, 3])
        self.assertEqual(len({m["dataset"]["seed"] for m in self.members}), 3)
        self.assertEqual([c["concurrency"] for c in self.configs], [2, 2, 1])
        self.assertEqual([c["max_payload_bytes_per_second"] for c in self.configs], [34, 33, 33])
        self.assertEqual({c["partition"]["mix_seed"] for c in self.configs}, {42})
        self.assertEqual(self.configs[2], partition(self.schedule, self.plan, 2, 2000))
        with self.assertRaises(ValueError):
            partition(dict(self.schedule, concurrency=2), self.plan, 2, 2000)

    def test_global_payload_ranges_cover_even_and_uneven_splits(self):
        for total in (10, 96):
            data = dict(self.plan["dataset"], objects=total)
            for n in (1, 2, 3):
                members = assign(data, self.endpoints[:n])
                objects = []
                for member in members:
                    payload = member["payload_range"]
                    objects.extend((payload["seed"], payload["start"] + i)
                                   for i in range(member["dataset"]["objects"]))
                self.assertEqual(objects, [(data["seed"], i) for i in range(total)])
        self.members[1]["payload_range"]["start"] -= 1
        with self.assertRaisesRegex(ValueError, "payload range"):
            validate_plan(self.plan, "test", self.endpoints)

    def test_duplicate_keys_rejected_even_through_different_frontends(self):
        self.members[2]["namespace"] = self.members[0]["namespace"]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate_plan(self.plan, "test", self.endpoints)

    def test_wrong_cluster_or_endpoint(self):
        with self.assertRaises(ValueError):
            validate_plan(self.plan, "other", self.endpoints)
        with self.assertRaises(ValueError):
            validate_plan(self.plan, "test", self.endpoints[::-1])

    def test_skew_includes_uncertainty_and_both_ends_of_run(self):
        a = clock_sample(1000, 1020, 20, 1050)
        b = clock_sample(1000, 1020, 20, 970)
        self.assertEqual(check_clocks([a, b], 102), 102)
        with self.assertRaises(ValueError):
            check_clocks([a, b], 100)
        with self.assertRaises(ValueError):
            clock_sample(1000, 5000, 20, 2000)

    def report(self, index):
        def row(n):
            return dict(scheduled=n, completed=n, dispatched=n, failed=0, missed=0,
                        scheduled_to_completion_us={str(5+index): n}, operations={})
        n = [2, 2, 1][index]
        phase = dict(row(n), name="load", offset_ms=0, missed_late=0, missed_busy=0,
                     missed_bandwidth=0, missed_no_live_key=0)
        return dict(manifest=self.members[index], config=self.configs[index], elapsed_us=200000,
                    timeline=dict(start_unix_us=2000, end_unix_us=202000, interval_ms=100,
                                  start_uncertainty_us=5, end_uncertainty_us=5, bins=[row(1), row(n-1)]),
                    phases=[phase])

    def test_aggregate_is_exact_and_lost_client_invalidates_run(self):
        reports = {i: self.report(i) for i in range(3)}
        for i, report in reports.items():
            validate_report(report, self.members[i], self.configs[i], 100)
        result = aggregate(reports, self.schedule, 3)
        self.assertEqual([b["scheduled"] for b in result["bins"]], [3, 2])
        self.assertEqual(result["phases"][0]["action_us"]["p50"], 6)
        del reports[1]
        with self.assertRaisesRegex(ValueError, "lost client"):
            aggregate(reports, self.schedule, 3)

    def test_late_start_clock_step_wrong_rank_and_missing_bins(self):
        for field, value in [("start_unix_us", 2200), ("end_unix_us", 202200), ("bins", [])]:
            report = self.report(1)
            report["timeline"][field] = value
            with self.assertRaises(ValueError):
                validate_report(report, self.members[1], self.configs[1], 100)
        with self.assertRaises(ValueError):
            validate_report(self.report(0), self.members[0], self.configs[1], 100)
        report = deepcopy(self.report(2))
        report["timeline"]["bins"].reverse()
        with self.assertRaisesRegex(ValueError, "wrong arrival bin"):
            validate_report(report, self.members[2], self.configs[2], 100)


if __name__ == "__main__":
    unittest.main()
