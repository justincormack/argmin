# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import unittest

from _workload_debt import Probe, evaluate, quiet, safety_scan
from _workload import (DEPTH, HTTP_EVENTS, SCAN_COUNTERS, WORK_EVENTS, admission_lines, admission_summary,
                       annotate, audit_progress, join, merge, parse_metrics)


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

    @staticmethod
    def admission_rows():
        rows = []
        for tick, count in enumerate([0, 90, 93, 94, 200]):
            row = sample(tick, 1)
            row["offset_us"] = tick * 50000
            lines = ["http_admission_limit 4", "http_admission_budget_us 15000",
                     f'http_admission_waiting{{method="GET"}} {4 - tick}',
                     f'http_admission_active{{method="GET"}} {4 - tick}',
                     'background_work_limit{class="reclaim_cleanup"} 8',
                     f'background_work_active{{class="reclaim_cleanup"}} {4 - tick}']
            for metric, label, events in (
                    ("http_admission", 'method="GET"', HTTP_EVENTS),
                    ("background_work_admission_by_class", 'class="reclaim_cleanup"', WORK_EVENTS)):
                for event in events:
                    labels = f'{{{label},event="{event}"}}'
                    lines.append(f"{metric}_total{labels} {count}")
                    lines.append(f"{metric}_elapsed_us_total{labels} {count * 7}")
            row["metrics"].update(parse_metrics("\n".join(lines)))
            rows.append(row)
        annotate(rows, 50000)
        return rows

    def test_admission_includes_only_whole_intervals_and_separates_gauges(self):
        rows = self.admission_rows()
        result = admission_summary(rows, 200000)
        self.assertEqual((result["first_offset_us"], result["last_offset_us"]), (50000, 150000))
        get = result["http"]["get"]
        self.assertEqual((get["peak_active"], get["peak_waiting"], get["limit"]), (3, 3, 4))
        self.assertEqual((get["admitted"], get["finished_elapsed_us"], get["budget_us"]), (4, 28, 15000))
        self.assertEqual((get["timed_out"], get["timed_out_elapsed_us"]), (4, 28))
        worker = result["background"]["reclaim_cleanup"]
        self.assertEqual((worker["limit"], worker["peak_active"]), (8, 3))
        self.assertEqual((worker["denied_limit"], worker["denied_limit_elapsed_us"]), (4, 28))
        self.assertEqual(worker["denied_known_damage_active"], 4)
        self.assertEqual(result["http"]["put"]["issue"], "missing_admission_metrics")

        self.assertIn("http get 4 3 3 timed_out 4 28", admission_lines(result))
        self.assertIn("background reclaim_cleanup 8 3 NA denied_limit 4 28", admission_lines(result))

    def test_partial_admission_evidence_is_a_collection_issue(self):
        rows = self.admission_rows()
        report = {"elapsed_us": 200000, "phases": [], "config": {"phases": []},
                  "timeline": {"interval_ms": 100, "start_unix_us": 1000, "end_unix_us": 201000,
                               "bins": [{"operations": {}} for _ in range(2)]}}
        result = join(report, rows)
        self.assertIn("missing_admission_metrics", result["issues"])
        self.assertEqual(result["admission"]["http"]["get"]["admitted"], 4)

    def test_admission_rejects_changed_limits_and_missing_evidence(self):
        rows = self.admission_rows()
        rows[2]["metrics"]["http_admission_limit"] = 2
        del rows[2]["metrics"]["background_reclaim_cleanup_finished_elapsed_us"]
        annotate(rows, 50000)
        result = admission_summary(rows, 200000)
        self.assertEqual(result["http"]["get"]["issue"], "admission_limit_changed")
        self.assertEqual(result["background"]["reclaim_cleanup"]["issue"], "missing_admission_metrics")
        for change in ("restart", "counter_reset", "gap"):
            rows[2]["issues"] = [change]
            self.assertEqual(admission_summary(rows, 200000)["issue"], "incomplete_admission_window")
        rows[2]["uncertainty_us"] = 120000
        self.assertEqual(admission_summary(rows, 200000)["issue"], "incomplete_admission_window")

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

    def test_scan_gauges_and_discovery_events(self):
        body = """
reclaim_scan_next_pg 8
reclaim_scan_progress_age_us 321
reclaim_scan_due_in_us 400
reclaim_scan_in_pass 1
reclaim_scan_batch_total 3
object_payload_reclaim_durable_scan_by_pg_total{pg_id="1",outcome="queued"} 2
object_payload_reclaim_durable_scan_by_pg_total{pg_id="5",outcome="queued"} 1
object_payload_reclaim_durable_scan_by_pg_total{pg_id="5",outcome="pg_capacity_deferred"} 3
"""
        rows = [sample(i, 4) for i in range(2)]
        rows[0]["metrics"].update(parse_metrics(body))
        rows[1]["metrics"].update(parse_metrics(body.replace("batch_total 3", "batch_total 4")))
        self.assertEqual(rows[0]["metrics"]["reclaim_discovery_queued"], 3)
        self.assertEqual(rows[0]["metrics"]["reclaim_discovery_pg_capacity_deferred"], 3)
        for k in ("next_pg", "progress_age_us", "due_in_us", "in_pass"):
            rows[1]["metrics"]["reclaim_scan_" + k] = 0
        annotate(rows, 50000)
        self.assertFalse(rows[1]["issues"])
        self.assertEqual(rows[1]["delta"]["reclaim_scan_batch_total"], 1)
        self.assertNotIn("reclaim_scan_next_pg", rows[1]["delta"])

    def scan_rows(self):
        rows = [self.observation(i, roots) for i, roots in enumerate([5, 5, 5, 2, 0])]
        for i, row in enumerate(rows):
            m = row["metrics"]
            m.update(dict.fromkeys(SCAN_COUNTERS, 0))
            m.update(reclaim_worker_active=0, reclaim_worker_completed_total=10 - row["pgs"][0]["roots"],
                     reclaim_scan_scanner_started_total=1, reclaim_scan_in_pass=int(i == 3),
                     reclaim_scan_safety_started_total=int(i >= 3),
                     reclaim_scan_safety_finished_total=int(i == 4),
                     reclaim_scan_pass_total=1 + int(i == 4),
                     reclaim_scan_pg_total=1 + int(i == 4),
                     reclaim_scan_batch_total=1 + int(i == 4),
                     reclaim_scan_retry_required_total=int(i == 4))
        annotate(rows, 50000)
        return rows

    def test_scan_requires_whole_periodic_pass_after_residual(self):
        rows = self.scan_rows()
        scan = safety_scan(rows, 49000, 1)
        self.assertEqual(scan["roots_at_zero_depth"], 5)
        self.assertEqual(scan["delta"]["reclaim_scan_retry_required_total"], 1)
        self.assertEqual(scan["roots_at_finish_observation"], 0)
        self.assertEqual(safety_scan(rows[:-1], 49000, 1)["issue"], "unconfirmed_safety_scan")
        rows[2]["metrics"].update(reclaim_scan_in_pass=1, reclaim_scan_safety_started_total=1)
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "unconfirmed_safety_scan")

    def test_retry_pass_and_late_safety_finish_cannot_substitute_for_safety_scan(self):
        rows = self.scan_rows()
        for row in rows:
            row["metrics"].update(reclaim_scan_safety_started_total=0, reclaim_scan_safety_finished_total=0)
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "unconfirmed_safety_scan")
        rows.append(self.observation(5, 0))
        rows[-1]["metrics"] = rows[-2]["metrics"].copy()
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "cleared_before_safety_scan")
        rows = self.scan_rows()
        rows[-1]["mono_us"] = 1049000
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "unconfirmed_safety_scan")
        rows = self.scan_rows()
        for row in rows:
            row["metrics"][DEPTH] = 1
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "no_zero_depth_residual")

    def test_scan_clear_between_http_and_sqlite_waits_for_following_scrape(self):
        for boundary in (2, 3):
            with self.subTest(boundary=boundary):
                rows = self.scan_rows()
                rows[boundary]["metrics"] = rows[1]["metrics"].copy()
                rows[boundary]["pgs"][0]["roots"] = 0
                rows[boundary + 1]["metrics"] = rows[-1]["metrics"].copy()
                rows[boundary + 1]["pgs"][0]["roots"] = 0
                rows = rows[:boundary + 2]
                annotate(rows, 50000)
                clear_us = rows[-1]["mono_us"] + rows[-1]["uncertainty_us"] - 49000
                scan = safety_scan(rows, 49000, 1, clear_us)
                self.assertNotIn("issue", scan)
                self.assertEqual(scan["worker_completions_to_clear"], 5)
                self.assertEqual(scan["finish_observed_mono_us"], rows[-1]["mono_us"])
                self.assertEqual(safety_scan(rows[:-1], 49000, 1)["issue"], "unconfirmed_safety_scan")

    def test_scan_failed_inspection_cannot_be_repaired_by_later_retry(self):
        for key in ("reclaim_scan_inspection_error_total", "reclaim_discovery_error",
                    "reclaim_discovery_wrong_pg"):
            with self.subTest(key=key):
                rows = self.scan_rows()
                for row in rows[3:]:
                    row["pgs"][0]["roots"] = 5
                    row["metrics"]["reclaim_worker_completed_total"] = 5
                rows[-1]["metrics"][key] = 1
                retry = self.observation(5, 0)
                retry["metrics"] = dict(rows[-1]["metrics"], reclaim_scan_pass_total=3,
                                        reclaim_scan_pg_total=3, reclaim_scan_batch_total=3,
                                        reclaim_worker_completed_total=10)
                rows.append(retry)
                rows.append(self.observation(6, 0))
                rows[-1]["metrics"] = retry["metrics"].copy()
                annotate(rows, 50000)
                self.assertEqual(safety_scan(rows, 49000, 1, 251100)["issue"], "safety_scan_inspection_error")

    def test_historical_inspection_errors_do_not_taint_clean_pass(self):
        rows = self.scan_rows()
        for row in rows:
            row["metrics"].update(reclaim_scan_inspection_error_total=2, reclaim_discovery_error=2)
        self.assertNotIn("issue", safety_scan(rows, 49000, 1))

    def test_scan_reconciles_worker_completions_with_writer_rows_through_clear(self):
        rows = self.scan_rows()
        rows.append(self.observation(5, 0))
        rows[-1]["metrics"] = rows[-2]["metrics"].copy()
        clear_us = 201100
        scan = safety_scan(rows, 49000, 1, clear_us)
        self.assertNotIn("issue", scan)
        self.assertEqual(scan["worker_completions_to_clear"], 5)
        rows[-1]["metrics"]["reclaim_worker_completed_total"] += 1
        scan = safety_scan(rows, 49000, 1, clear_us)
        self.assertEqual(scan["issue"], "unreconciled_worker_completions")
        rows[-1]["metrics"]["reclaim_scan_scanner_started_total"] = 2
        self.assertEqual(safety_scan(rows, 49000, 1, clear_us)["issue"], "discontinuous_scanner")

    def test_scan_rejects_missing_metrics_restarts_and_partial_coverage(self):
        rows = self.scan_rows()
        rows[-1]["metrics"]["reclaim_scan_pg_total"] = 1
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "inconsistent_safety_scan")
        rows = self.scan_rows()
        rows[3]["metrics"]["reclaim_scan_scanner_started_total"] = 2
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "discontinuous_scanner")
        rows = self.scan_rows()
        del rows[3]["metrics"]["reclaim_scan_batch_total"]
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "incomplete_scan_samples")
        rows = self.scan_rows()
        rows[3]["issues"] = ["gap"]
        self.assertEqual(safety_scan(rows, 49000, 1)["issue"], "incomplete_scan_samples")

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
                CREATE TABLE object_segments_reclaims(bucket, key, created_at);
                INSERT INTO object_segments_reclaims VALUES ('a','w/objects/01',7), ('b','w/objects/01',1),
                    ('a','w/owner',1), ('a','w/objects-other/01',1), ('a','x/objects/01',1),
                    ('a','w/objects/02',9);
            """)
            writer = dict(namespace="w", dataset=dict(bucket="a"))
            probe = Probe(stack, Path(root), os.getpid(), writer)
            self.assertEqual(probe.read(), [dict(roots=2, epoch=2, applied=66, checkpoint=2, oldest_created_ms=7)])
            with self.assertRaises(sqlite3.OperationalError):
                probe.connections[0].execute("DELETE FROM object_segments_reclaims")
            path.unlink()
            with self.assertRaises(FileNotFoundError):
                probe.read()


if __name__ == "__main__":
    unittest.main()
