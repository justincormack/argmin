# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import unittest

from _workload import DEPTH, annotate, join, merge, parse_metrics


def sample(tick, completed, identity="1:40"):
    metrics = {} if completed is None else {DEPTH: 2, "reclaim_completed": completed}
    return {"mono_us": tick * 50000, "unix_us": tick * 50000 + 1000,
            "uncertainty_us": 100, "metrics": metrics, "server": {"identity": identity}}


class Collection(unittest.TestCase):
    def test_histograms_merge_by_numeric_boundary_before_ranking(self):
        def interval(counts):
            return {"operations": {"GET": {"latency_us": counts, "first_byte_us": {}}}}
        summary = merge([interval({"100": 1, "9": 90}), interval({"10": 7, "100": 2})])
        self.assertEqual(summary["GET"]["latency_us"],
                         {"samples": 100, "p50": 9, "p95": 10, "p99": 100, "p99.9": 100})
        self.assertEqual(summary["GET"]["first_byte_us"], {"samples": 0})

    def test_dimension_rollup_and_absent_event(self):
        metrics = parse_metrics("""
object_payload_reclaim_event_by_pg_total{pg_id="1",event="completed"} 11
object_payload_reclaim_event_by_pg_total{pg_id="5",event="completed"} 9
background_work_admission_by_class_total{class="reclaim_cleanup",event="finished"} 30
object_payload_reclaim_outstanding_depth 0
""")
        self.assertEqual(metrics, {"reclaim_completed": 20, "background_reclaim_cleanup_finished": 30, DEPTH: 0})
        self.assertNotIn(DEPTH, parse_metrics("storage_rpc_active_total 0"))

    def test_restart_with_increasing_counter_and_reset(self):
        rows = [sample(0, 2), sample(1, 4), sample(2, 7, "1:41"), sample(3, 1, "1:41")]
        annotate(rows, 50000)
        self.assertEqual(rows[1]["delta"], {"reclaim_completed": 2})
        self.assertIn("restart", rows[2]["issues"])
        self.assertIn("counter_reset", rows[3]["issues"])
        self.assertEqual([r["delta"] for r in rows[2:]], [{}, {}])

    def test_missing_samples_do_not_bridge_counters_or_imply_drain(self):
        rows = [sample(0, 4), sample(1, None), sample(2, 7), sample(5, 11), sample(6, None)]
        annotate(rows, 50000)
        self.assertIn("gap", rows[3]["issues"])
        self.assertIn("missing_metrics", rows[1]["issues"])
        self.assertTrue(all(not row["delta"] for row in rows))

    def test_short_final_bin_and_shifted_interference_keep_raw_boundaries(self):
        report = {"elapsed_us": 200030, "phases": [], "config": {"phases": []},
                  "timeline": {"interval_ms": 100, "start_unix_us": 1000, "end_unix_us": 201030,
                               "bins": [{"operations": {}} for _ in range(3)]}}
        other = {"elapsed_us": 150000,
                 "timeline": {"start_unix_us": 12000, "end_unix_us": 162000, "bins": [{}, {}]}}
        result = join(report, [sample(i, i) for i in range(4)], other)
        self.assertEqual(result["issues"], {})
        self.assertEqual(result["bins"][-1]["duration_us"], 30)
        self.assertEqual(result["bins"][-1]["samples"], [])
        self.assertEqual([b["interference_bins"] for b in result["bins"]], [[0], [0, 1], []])

    def test_preflight_deltas_excluded_even_when_first_sample_is_at_start(self):
        report = {"elapsed_us": 100000, "phases": [], "config": {"phases": []},
                  "timeline": {"interval_ms": 100, "start_unix_us": 51000, "end_unix_us": 151000,
                               "bins": [{"operations": {}}]}}
        rows = [sample(0, 0), sample(1, 54), sample(2, 54), sample(3, 100)]
        for row, errors, deferred in zip(rows, [0, 9, 10, 13], [0, 3, 5, 9]):
            row["metrics"].update(reclaim_error=errors, reclaim_pg_capacity_deferred=deferred)
        result = join(report, rows)
        self.assertEqual(result["observed_completion_delta"], 0)
        self.assertEqual(result["observed_reclaim_error_delta"], 1)
        self.assertEqual(result["observed_pg_capacity_deferred_delta"], 2)
        self.assertIsNone(join(report, rows[:2])["observed_completion_delta"])

    def test_paired_windows_must_overlap_for_positive_duration(self):
        report = {"elapsed_us": 100000, "phases": [], "config": {"phases": []},
                  "timeline": {"interval_ms": 100, "start_unix_us": 101000, "end_unix_us": 201000,
                               "bins": [{"operations": {}}]}}
        for start, overlaps in [(0, False), (1000, False), (1001, True),
                                (200999, True), (201000, False), (300000, False)]:
            with self.subTest(start=start):
                other = {"elapsed_us": 100000, "timeline": {"start_unix_us": start,
                         "end_unix_us": start + 100000, "bins": [{}]}}
                result = join(report, [sample(2, 0), sample(3, 1)], other)
                self.assertEqual(result["issues"], {} if overlaps else {"missing_interference_overlap": 1})

    def test_post_run_zero_does_not_hide_remaining_work(self):
        rows = [sample(0, 1), sample(1, 5), sample(2, 7)]
        rows[-1]["metrics"][DEPTH] = 0
        report = {"elapsed_us": 100000, "phases": [], "config": {"phases": []},
                  "timeline": {"interval_ms": 100, "start_unix_us": 1000, "end_unix_us": 101000,
                               "bins": [{"operations": {}}]}}
        result = join(report, rows)
        self.assertEqual(result["final_outstanding"], 2)
        self.assertEqual(result["observed_completion_delta"], 4)

    def test_restart_across_a_process_gap(self):
        rows = [sample(0, 2), sample(1, None), sample(2, 8, "2:42")]
        rows[1]["server"] = None
        annotate(rows, 50000)
        self.assertIn("missing_process", rows[1]["issues"])
        self.assertIn("restart", rows[2]["issues"])
        self.assertEqual(rows[2]["delta"], {})

    def test_join_preserves_gaps_phase_boundaries_and_clock_steps(self):
        rows = [sample(0, 1), sample(1, 5), sample(4, None)]
        rows[2]["unix_us"] += 10000
        report = {"elapsed_us": 300000, "phases": [{"name": "load", "offset_ms": 0},
                  {"name": "idle", "offset_ms": 150}],
                  "config": {"phases": [{"duration_ms": 150}, {"duration_ms": 150}]},
                  "timeline": {"interval_ms": 100, "start_unix_us": 1000, "end_unix_us": 301000,
                               "bins": [{"operations": {}} for _ in range(3)]}}
        result = join(report, rows)
        self.assertEqual([b["samples"] for b in result["bins"]], [[0, 1], [], [2]])
        self.assertEqual(result["bins"][1]["phases"], ["load", "idle"])
        self.assertEqual(result["observed_completion_delta"], 4)
        self.assertEqual(result["issues"]["missing_interval"], 1)
        self.assertIn("clock_unreliable", result["issues"])
        self.assertIsNone(result["final_outstanding"])


if __name__ == "__main__":
    unittest.main()
