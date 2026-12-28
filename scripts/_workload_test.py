# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import unittest

from _workload_debt import Probe, evaluate, quiet
from _workload import DEPTH, audit_progress, annotate, join, merge, parse_metrics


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


class Interference(unittest.TestCase):
    report = {"timeline": {"start_unix_us": 25000}, "elapsed_us": 75000}

    @staticmethod
    def observation(tick, roots, applied=65, checkpoint=65):
        row = sample(tick, 0)
        row["metrics"][DEPTH] = 0
        row["issues"] = []
        row["pgs"] = [dict(roots=roots, epoch=1, applied=applied, checkpoint=checkpoint)]
        return row

    def test_drain_requires_both_durable_signals_and_two_post_exit_observations(self):
        rows = [self.observation(0, 0, 1, 1), self.observation(1, 12, 65, 1),
                self.observation(2, 7), self.observation(3, 0), self.observation(4, 0)]
        self.assertFalse(quiet(rows[2]))
        result = evaluate(rows, self.report, self.report, 95000, 1)
        self.assertEqual(result["issues"], [])
        self.assertEqual(result["confirmed_clear_us_after_exit"], 105100)
        self.assertEqual(result["progress"], {"net_root_decreases": 12, "due_pgs_checkpointed": 1})
        result = evaluate(rows[:-1], self.report, self.report, 95000, 1)
        self.assertIn("drain_unconfirmed", result["issues"])

    def test_late_clear_does_not_override_residual(self):
        rows = [self.observation(0, 0, 1, 1), self.observation(1, 4, 65, 1),
                self.observation(3, 3), self.observation(22, 0), self.observation(23, 0)]
        result = evaluate(rows, self.report, self.report, 95000, 1)
        self.assertEqual(result["remaining"], {"roots": 3, "due_pgs": 0})
        self.assertIsNone(result["confirmed_clear_us_after_exit"])

    def test_outside_overlap_missing_and_restart_fail_closed(self):
        rows = [self.observation(0, 0, 1, 1), self.observation(1, 0, 64, 1),
                self.observation(2, 7, 65, 1), self.observation(3, 0), self.observation(4, 0)]
        rows[3]["issues"] = ["restart"]
        rows[4]["pgs"] = None
        result = evaluate(rows, self.report, self.report, 95000, 1)
        self.assertCountEqual(result["issues"], ["no_checkpoint_pressure", "no_reclaim_pressure",
                                                 "incomplete_debt_samples", "drain_unconfirmed"])
        self.assertIsNone(result["remaining"])

    def test_audit_needs_a_complete_traversal_and_physical_work(self):
        rows = [self.observation(1, 0), self.observation(2, 0)]
        for i, row in enumerate(rows):
            row["metrics"].update(shard_scavenger_pass_total=i, shard_scavenger_files_total=32*i,
                                  shard_scavenger_physical_pg_total=4*i, shard_scavenger_scan_incomplete_total=0)
        report = dict(self.report, elapsed_us=100000)
        self.assertEqual(audit_progress(report, rows, 8)["issue"], "unconfirmed_audit_pass")
        rows[1]["metrics"]["shard_scavenger_pass_total"] = 2
        self.assertNotIn("issue", audit_progress(report, rows, 8))
        self.assertEqual(audit_progress(report, rows, 9)["issue"], "insufficient_audit_files")
        rows[1]["metrics"]["shard_scavenger_scan_incomplete_total"] = 1
        self.assertEqual(audit_progress(report, rows, 8)["issue"], "incomplete_audit_scan")

    @unittest.skipUnless(__import__("sys").platform == "linux", "requires process file descriptors")
    def test_read_only_probe_matches_server_and_writer(self):
        import contextlib
        import os
        from pathlib import Path
        import sqlite3
        import tempfile
        with tempfile.TemporaryDirectory() as root, contextlib.ExitStack() as stack:
            path = Path(root) / "node-0000/pg-0000/metadata.db"
            path.parent.mkdir(parents=True)
            db = stack.enter_context(contextlib.closing(sqlite3.connect(path)))
            db.executescript("""
                CREATE TABLE metadata_command_replica_state(singleton, cluster_epoch, applied_log_index);
                INSERT INTO metadata_command_replica_state VALUES (0, 2, 66);
                CREATE TABLE metadata_command_checkpoints(cluster_epoch, pg_id, applied_log_index);
                INSERT INTO metadata_command_checkpoints VALUES (1,0,55), (2,0,2);
                CREATE TABLE object_segments_reclaims(bucket, key);
                INSERT INTO object_segments_reclaims VALUES ('a','w/objects/01'), ('b','w/objects/01'),
                    ('a','w/owner'), ('a','w/objects-other/01'), ('a','x/objects/01');
            """)
            writer = dict(namespace="w", dataset=dict(bucket="a"))
            probe = Probe(stack, Path(root), os.getpid(), writer)
            self.assertEqual(probe.read(), [dict(roots=1, epoch=2, applied=66, checkpoint=2)])
            with self.assertRaises(sqlite3.OperationalError):
                probe.connections[0].execute("DELETE FROM object_segments_reclaims")
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                probe.read()


if __name__ == "__main__":
    unittest.main()
