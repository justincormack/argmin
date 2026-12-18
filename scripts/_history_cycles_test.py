# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Reject failures hidden by individually successful cycle snapshots."""

import copy
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import _history_cycles as cycles
import _history_storage as storage


class CycleGate(unittest.TestCase):
    def setUp(self):
        self.run, self.history, self.evidence = copy.deepcopy(baseline)
        self.processes = copy.deepcopy(processes)
        self.assertTrue(self.verdict()["passed"])

    def verdict(self):
        return cycles.evaluate_evidence(self.run, self.history, self.evidence, 0, self.processes)

    def final_write_pair(self):
        trial = self.evidence[-1][0]["trial"]
        ids = [event["id"] for event in self.history["events"]
               if event["event"] == "invoke" and event["key"] == trial["control_after"]]
        self.assertEqual(len(ids), 2)
        return ids

    def test_retained_shards_change_between_cycles(self):
        prior_key = self.evidence[1][0]["trial"]["retained"][0][0]
        for phase in storage.PHASES:
            for shard in self.evidence[1][1][phase]["shards"][prior_key]:
                if shard["sha256"]:
                    shard["sha256"] = "ab" * 32
        result = self.verdict()
        self.assertTrue(result["cycles"][1]["passed"])
        self.assertFalse(result["passed"])
        self.assertIn(f"retained {prior_key} changed between cycles",
                      result["boundaries"][0]["blockers"])

    def test_retained_write_cannot_be_omitted_or_replaced(self):
        if len(self.evidence) < 3:
            self.skipTest("needs a traffic cycle followed by another cycle")
        trial = self.evidence[2][0]["trial"]
        independent = self.evidence[1][0]["trial"]["independent_write"]
        self.assertIn(independent, [key for key, _ in trial["retained"]])
        trial["retained"] = [entry for entry in trial["retained"] if entry[0] != independent]
        trial["retained"].append(trial["retained"][0])
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn("duplicate retained key", result["retained_blockers"]["cycle-3"])
        self.assertIn("retained keys or PGs differ from preceding successful PUTs",
                      result["retained_blockers"]["cycle-3"])

    def test_retained_pg_cannot_change(self):
        self.evidence[1][0]["trial"]["retained"][0][1] = 2
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn("retained keys or PGs differ from preceding successful PUTs",
                      result["retained_blockers"]["cycle-2"])

    def test_retained_first_cycle_must_be_empty(self):
        self.evidence[0][0]["trial"]["retained"] = [["invented", 0]]
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn("retained keys or PGs differ from preceding successful PUTs",
                      result["retained_blockers"]["cycle-1"])

    def test_replica_regression_between_cycles(self):
        for store in ("3/0", "3/1"):
            self.evidence[1][1]["before"]["stores"][store]["applied"][1] = 1
        result = self.verdict()
        self.assertTrue(result["cycles"][1]["passed"])
        self.assertFalse(result["passed"])
        self.assertIn("cycle-2-before", result["cross_cycle_log_blockers"])

    def test_unrecorded_request_between_cycles(self):
        for phase in storage.PHASES:
            for sample in storage.SAMPLES:
                self.evidence[1][1][phase][sample]["request_start_total"] += 1
        result = self.verdict()
        self.assertTrue(result["cycles"][1]["passed"])
        self.assertFalse(result["passed"])
        self.assertIn("unexpected request count between cycles",
                      result["boundaries"][0]["blockers"])

    def test_missing_final_participant(self):
        self.processes["storage2"]["alive"] = False
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertFalse(result["participants_ok"])

    def test_incarnation_rollback_between_cycles(self):
        if len(self.evidence) < 3:
            self.skipTest("needs three incarnations")
        for snapshot in self.evidence[2][1].values():
            old = storage.incarnation(snapshot)
            if old is None:
                continue
            snapshot["diagnostics"] = snapshot["diagnostics"].replace(
                f"node_id=2 incarnation={old} ", f"node_id=2 incarnation={old - 1} ")
        result = self.verdict()
        self.assertTrue(result["cycles"][2]["passed"])
        self.assertFalse(result["passed"])
        self.assertIn("storage incarnation changed between cycles",
                      result["boundaries"][1]["blockers"])
        self.assertTrue(result["incarnation_blockers"])

    def test_serving_incarnation_regression_after_recovery(self):
        snapshot = self.evidence[1][1]["after_writes"]
        old = storage.incarnation(snapshot)
        snapshot["diagnostics"] = snapshot["diagnostics"].replace(
            f"node_id=2 incarnation={old} ", f"node_id=2 incarnation={old - 1} ")
        result = self.verdict()
        self.assertTrue(result["cycles"][1]["passed"])
        self.assertFalse(result["passed"])
        self.assertTrue(result["incarnation_blockers"])

    def test_missing_observation_for_history_put(self):
        put_id, _ = self.final_write_pair()
        attempts = self.run["observations"]["attempts"]
        attempts[:] = [attempt for attempt in attempts if attempt["id"] != put_id]
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), len(self.evidence))
        self.assertIn(f"attempt {put_id} lacks invocation, finish or observation",
                      result["attempt_correspondence_blockers"])
        self.assertIn("post-validation PUT/GET sequence missing or outside phase",
                      result["cycles"][-1]["post_validation"]["blockers"])

    def test_observation_without_history_attempt(self):
        extra = copy.deepcopy(self.run["observations"]["attempts"][-1])
        extra["id"] = 999999
        self.run["observations"]["attempts"].append(extra)
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), len(self.evidence))
        self.assertIn("attempt 999999 lacks invocation, finish or observation",
                      result["attempt_correspondence_blockers"])

    def test_final_write_pair_outside_phase(self):
        pair = self.final_write_pair()
        drain = self.run["phase_barriers"][f"cycle-{len(self.evidence)}-written"]["drained_ns"]
        for offset, identifier in enumerate(pair, start=1):
            attempt = next(a for a in self.run["observations"]["attempts"]
                           if a["id"] == identifier)
            attempt["start_ns"] = drain + 2 * offset
            attempt["end_ns"] = drain + 2 * offset + 1
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), len(self.evidence))
        self.assertIn("post-validation PUT/GET sequence missing or outside phase",
                      result["cycles"][-1]["post_validation"]["blockers"])

    def test_reversed_final_pairs_cannot_use_observation_array_order(self):
        trial = self.evidence[-1][0]["trial"]
        ids = [event["id"] for event in self.history["events"]
               if event["event"] == "invoke" and
               event["key"] in (trial["affected_after"], trial["control_after"])]
        self.assertEqual(len(ids), 4)
        events = self.history["events"]
        start = next(index for index, event in enumerate(events)
                     if event["event"] == "invoke" and event["id"] == ids[0])
        first, second = events[start:start + 4], events[start + 4:start + 8]
        self.assertEqual([event["id"] for event in first if event["event"] == "invoke"], ids[:2])
        self.assertEqual([event["id"] for event in second if event["event"] == "invoke"], ids[2:])
        events[start:start + 8] = second + first
        attempts = {attempt["id"]: attempt for attempt in self.run["observations"]["attempts"]}
        intervals = [(attempts[identifier]["start_ns"], attempts[identifier]["end_ns"])
                     for identifier in ids]
        for identifier, (begin, end) in zip(ids[2:] + ids[:2], intervals):
            attempts[identifier]["start_ns"] = begin
            attempts[identifier]["end_ns"] = end
        for position, event in enumerate(events, start=1):
            if event["event"] == "finish":
                attempts[event["id"]]["finish_event"] = position
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(result["cycles"][-1]["post_validation"]["blockers"], [])
        self.assertIn("observation order differs from history invocation order",
                      result["attempt_correspondence_blockers"])

    def test_sequential_attempt_intervals_cannot_overlap(self):
        attempts = self.run["observations"]["attempts"]
        attempts[1]["start_ns"] = attempts[0]["end_ns"] - 1
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn(f"attempt {attempts[1]['id']} overlaps preceding attempt {attempts[0]['id']}",
                      result["attempt_correspondence_blockers"])

    def test_failed_final_put_preserves_cycle_diagnostics(self):
        put_id, _ = self.final_write_pair()
        attempt = next(a for a in self.run["observations"]["attempts"]
                       if a["id"] == put_id)
        attempt["status"] = 503
        finish = next(event for event in self.history["events"]
                      if event["event"] == "finish" and event["id"] == put_id)
        finish["outcome"]["status"] = 503
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), len(self.evidence))
        self.assertEqual(result["attempt_correspondence_blockers"], [])
        self.assertIn(f"PUT {put_id} lacks a complete success",
                      result["cycles"][-1]["write_blockers"])
        self.assertEqual(result["cycles"][-1]["fault"], "exercised")
        self.assertIn("outage_ms", result["cycles"][-1])
        self.assertIn("return_ms", result["cycles"][-1])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "history-cycles").mkdir()
            for cycle in range(1, len(self.evidence) + 1):
                (root / f"cycle-{cycle}").mkdir()
            with (patch.object(cycles, "load_evidence",
                               return_value=(self.run, self.history, self.evidence)),
                  patch.object(storage, "participants", return_value=self.processes)):
                self.assertEqual(cycles.main(root, len(self.evidence), 0, []), 1)
            saved = storage.load(root / "history-cycles", "result")
            self.assertEqual(len(saved["cycles"]), len(self.evidence))
            for cycle in range(1, len(self.evidence) + 1):
                self.assertIn("fault", storage.load(root / f"cycle-{cycle}", "result"))


if __name__ == "__main__":
    root = Path(sys.argv.pop(1))
    run = storage.load(root / "history-cycles", "run")
    count = run.get("cycles")
    if type(count) is not int or not 2 <= count <= 16:
        raise SystemExit("history cycle regression requires 2 through 16 recorded cycles")
    baseline = cycles.load_evidence(root, count)
    processes = storage.load(root / "history-cycles", "result")["participants"]
    unittest.main()
