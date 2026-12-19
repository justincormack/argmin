# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Mutate a captured two-fault trial without changing its saved evidence."""

from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import _history_spare_cycles as gate
from _history_storage import read_db


class SpareCyclesGate(unittest.TestCase):
    def setUp(self):
        self.overrides = {}
        self.transition_overrides = {}
        self.missing = set()
        for phase in ("quiet_end", "after_reads", "after_writes"):
            sample = deepcopy(real_load(root / "cycle-2", phase))
            # Older captures include the former primary's stranded backfill.
            # Preserve every other obligation when building the mutation baseline.
            sample["stores"]["0/2"]["work"].pop("placed_segment_shard_backfills", None)
            self.overrides[("cycle-2", phase)] = sample
        self.processes = real_load(root / "cycle-2", "after_writes")["participants"]
        self.assertTrue(self.verdict()["passed"])

    def load(self, directory, name):
        key = (directory.name, name)
        if key in self.missing:
            raise FileNotFoundError(f"missing {directory.name}/{name}.json")
        return deepcopy(self.overrides[key] if key in self.overrides else real_load(directory, name))

    def verdict(self):
        def read_text(path, *args, **kwargs):
            key = (path.parent.name, path.name)
            if key in self.transition_overrides:
                return "\n".join(json.dumps(sample) for sample in self.transition_overrides[key])
            return real_read_text(path, *args, **kwargs)

        with (patch.object(gate, "load", side_effect=self.load),
              patch.object(Path, "read_text", autospec=True, side_effect=read_text)):
            return gate.evaluate(root, 0, self.processes)

    def test_inactive_metadata_cannot_preserve_retained_object(self):
        trial = real_load(root / "cycle-2", "scenario")["trial"]
        key = trial["retained"][0][0]
        sample = self.overrides["cycle-2", "after_writes"]
        for node in (0, 2, 3):
            rows = sample["stores"][f"3/{node}"]["segments"]
            sample["stores"][f"3/{node}"]["segments"] = [row for row in rows if row[0] != key]
        self.assertTrue(any(row[0] == key for row in sample["stores"]["3/1"]["segments"]))
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn(f"{key} missing or changed active metadata segment",
                      result["cycles"][1]["blockers"]["after_writes"])

    def test_live_sqlite_segments_match_saved_json(self):
        scenario = real_load(root / "cycle-2", "scenario")
        source = real_load(root / "cycle-2", "before")
        live = deepcopy(real_load(root / "cycle-2", "after_writes"))
        for node in (0, 2, 3):
            directory = root / f"storage-node-{node:04}/pg-0003"
            live["stores"][f"3/{node}"] = read_db(directory, scenario["trial"]["bucket"])
        sources = [(key, pg, source) for key, pg in gate.keys_before(scenario["trial"])]
        for key, pg, _ in sources:
            self.assertEqual(gate.segment_identity(source, key, pg),
                             gate.segment_identity(live, key, pg))
        issues = gate.recovery_blockers(live, [0, 2, 3], sources, {"0": "2"})
        self.assertFalse([issue for issue in issues if "active metadata segment" in issue])

    def test_frontend_identity_survives_readmission(self):
        readmitted = deepcopy(real_load(root / "cycle-1", "readmitted"))
        readmitted["participants"]["frontend"]["pid"] += 1
        self.overrides["cycle-1", "readmitted"] = readmitted
        self.processes = deepcopy(self.processes)
        self.processes["frontend"]["pid"] += 1
        transitions = [json.loads(line) for line in
                       real_read_text(root / "cycle-2/transitions.jsonl").splitlines()]
        for sample in transitions:
            if "participants" in sample:
                sample["participants"]["frontend"]["pid"] += 1
        self.transition_overrides["cycle-2", "transitions.jsonl"] = transitions
        for phase in gate.PHASES:
            sample = self.load(root / "cycle-2", phase)
            sample["participants"]["frontend"]["pid"] += 1
            self.overrides["cycle-2", phase] = sample
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(result["cycles"][1]["survivors"])
        self.assertIn("frontend changed during readmission", result["boundary_blockers"])

    def test_stopped_victim_cannot_revive_during_retry(self):
        transitions = [json.loads(line) for line in
                       real_read_text(root / "cycle-2/transitions.jsonl").splitlines()]
        # A clean run may settle on the first closing snapshot.
        retry = self.load(root / "cycle-2", "quiet_end")
        retry["at_ns"] = (transitions[-1]["at_ns"] + retry["at_ns"]) // 2
        transitions.append(retry)
        self.transition_overrides["cycle-2", "transitions.jsonl"] = transitions
        self.assertTrue(self.verdict()["passed"])
        retry["participants"]["storage1"]["alive"] = True
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(result["cycles"][1]["fault"], "unexercised")

    def test_readmission_snapshot_maintenance_progress_fails(self):
        name = "shard_backfill_shards_written_total"
        readmitted = deepcopy(real_load(root / "cycle-1", "readmitted"))
        readmitted["metrics"][name] += 1
        self.overrides["cycle-1", "readmitted"] = readmitted
        for phase in gate.PHASES:
            sample = self.load(root / "cycle-2", phase)
            for point in ("metrics_start", "metrics"):
                sample[point][name] += 1
            self.overrides["cycle-2", phase] = sample
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(result["cycles"][1]["passed"])
        self.assertIn(f"{name} changed across readmission boundary", result["boundary_blockers"])

    def test_readmission_pending_work_and_queue_fail(self):
        for kind in ("durable", "queue"):
            readmitted = deepcopy(real_load(root / "cycle-1", "readmitted"))
            if kind == "durable":
                readmitted["stores"]["0/2"]["work"]["placed_segment_shard_backfills"] = [[0]]
                expected = "readmitted 0/2 outstanding work"
            else:
                readmitted["metrics"]["shard_backfill_queue_depth"] = 1
                expected = "readmitted shard_backfill_queue_depth"
            self.overrides["cycle-1", "readmitted"] = readmitted
            result = self.verdict()
            self.assertFalse(result["passed"])
            self.assertTrue(result["cycles"][1]["passed"])
            self.assertIn(expected, result["boundary_blockers"])

    def test_slow_closing_snapshot_restarts_live_settling(self):
        scenario = real_load(root / "cycle-2", "scenario")
        before = real_load(root / "cycle-2", "before")
        down = real_load(root / "cycle-2", "down")
        template = real_load(root / "cycle-2", "quiet_end")
        base = down["start_ns"]

        def sample(seconds, full=False):
            observation = deepcopy(template)
            observation["at_ns"] = base + int(seconds * 1e9)
            if full:
                observation["start_ns"] = observation["at_ns"]
                observation["end_ns"] = observation["at_ns"] + 100_000_000
            return observation

        polls = [sample(seconds) for seconds in (54, 54.5, 55, 55.5,
                                                57.7, 58.2, 58.7, 59.2)]
        full = [sample(57.2, True), sample(59.7, True)]
        clock = [base + int(seconds * 1e9) for seconds in
                 (54, 54.5, 55, 55.5, 56, 57.7, 58.2, 58.7, 59.2, 59.7)]
        with (TemporaryDirectory() as tmp,
              patch.object(gate, "load", side_effect=lambda _, phase: before if phase == "before" else down),
              patch.object(gate, "observe", side_effect=polls),
              patch.object(gate.spare, "snapshot", side_effect=full) as snapshots,
              patch.object(gate, "recovery_blockers", side_effect=lambda *_: []),
              patch.object(gate.time, "monotonic_ns", side_effect=clock),
              patch.object(gate.time, "sleep")):
            try:
                result = gate.observe_replacement(Path(tmp), "", "", scenario, 143, [])
            except StopIteration:
                self.fail("observer exhausted simulated observations")
            transitions = [json.loads(line) for line in
                           (Path(tmp) / "transitions.jsonl").read_text().splitlines()]
        self.assertEqual(snapshots.call_count, 2)
        self.assertEqual(result["at_ns"], base + 59_700_000_000)
        self.assertTrue(any("settling observation gap" in row.get("blockers", [])
                            for row in transitions))

    def test_second_spare_requires_readmitted_incarnation_and_lease(self):
        sample = self.overrides["cycle-2", "quiet_end"]
        original = deepcopy(sample["nodes"]["0"])
        for field, value in (("incarnation", "1"), ("lease_deadline_ms", "-")):
            sample["nodes"]["0"][field] = value
            result = self.verdict()
            self.assertFalse(result["passed"])
            self.assertFalse(result["cycles"][1]["converged_before_reads"])
            sample["nodes"]["0"] = deepcopy(original)

    def test_authority_change_between_cycles_fails(self):
        transitions = [json.loads(line) for line in
                       real_read_text(root / "cycle-2/transitions.jsonl").splitlines()]
        self.transition_overrides["cycle-2", "transitions.jsonl"] = transitions
        samples = [*transitions]
        for phase in gate.PHASES:
            sample = self.load(root / "cycle-2", phase)
            self.overrides["cycle-2", phase] = sample
            samples.append(sample)
        for sample in samples:
            for clock in sample["voters"].values():
                clock["current_raft_term"] = "2"
                clock["bound_raft_term"] = "2"
                clock["generation"] = "2"
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(result["cycles"][1]["stable_authority"])
        self.assertTrue(result["authority_blockers"])

    def test_fresh_put_requires_observed_epoch(self):
        key = real_load(root / "cycle-2", "scenario")["trial"]["affected_after"]
        sample = self.overrides["cycle-2", "after_writes"]
        for store in sample["stores"].values():
            for row in store["segments"]:
                if row[0] == key:
                    row[4] = 1
        for shard in sample["shards"][key]:
            shard["epoch"] = 1
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(any("unobserved placement epoch" in issue
                            for issue in result["cycles"][1]["write_blockers"]))

    def test_missing_settling_observations_fail(self):
        self.transition_overrides["cycle-2", "transitions.jsonl"] = []
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn("replacement settling interval unconfirmed",
                      result["cycles"][1]["blockers"]["quiet_end"])

    def test_sparse_settling_observations_fail(self):
        samples = [json.loads(line) for line in
                   real_read_text(root / "cycle-2/transitions.jsonl").splitlines()]
        route = real_load(root / "cycle-2", "quiet_end")["routes"]
        matching = [index for index, sample in enumerate(samples) if sample["routes"] == route]
        self.assertGreater(len(matching), 2)
        self.transition_overrides["cycle-2", "transitions.jsonl"] = [
            sample for index, sample in enumerate(samples)
            if index not in matching or index == matching[0]]
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertFalse(result["cycles"][1]["settling_cadence"])

    def test_early_poll_gap_starts_new_settling_interval(self):
        samples = [json.loads(line) for line in
                   real_read_text(root / "cycle-2/transitions.jsonl").splitlines()]
        # Preserve the complete settling interval even when the first
        # successful observation was enough to close the trial.
        closed = self.overrides["cycle-2", "quiet_end"]
        start = len(samples) + 1 - self.verdict()["cycles"][1]["settling_observations"]
        early = deepcopy(samples[start])
        early["at_ns"] -= (gate.MAX_SETTLING_POLL_GAP_MS + 1) * 1_000_000
        prefix = [s for s in samples[:start] if s["at_ns"] < early["at_ns"]]
        self.transition_overrides["cycle-2", "transitions.jsonl"] = [
            *prefix, early, *samples[start:]]
        result = self.verdict()
        self.assertTrue(result["passed"])
        self.assertTrue(result["cycles"][1]["settled"])
        self.assertEqual(result["cycles"][1]["settled_ms"],
                         (closed["at_ns"] - samples[start]["at_ns"]) / 1e6)

    def test_placement_epoch_regression_after_activation_fails(self):
        sample = self.overrides["cycle-2", "after_reads"]
        for route in sample["routes"].values():
            route["epoch"] = str(int(route["epoch"]) - 1)
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(any("placement epoch regressed" in issue
                            for issue in result["boundary_blockers"]))

    def test_missing_put_finish_preserves_cycle_reports(self):
        history = deepcopy(real_load(root / "history-spare-cycles", "history"))
        run = real_load(root / "history-spare-cycles", "run")
        identifier = next(attempt["id"] for attempt in run["observations"]["attempts"]
                          if attempt["id"] in [event["id"] for event in history["events"]
                                               if event["event"] == "invoke"
                                               and event["request"]["method"] == "PUT"])
        history["events"] = [event for event in history["events"]
                             if event["id"] != identifier or event["event"] != "finish"]
        self.overrides["history-spare-cycles", "history"] = history
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), 2)
        self.assertTrue(result["attempt_correspondence_blockers"])
        self.assertTrue(result["cycles"][0]["write_blockers"])

    def test_missing_initial_map_preserves_cycle_reports(self):
        sample = deepcopy(real_load(root / "cycle-2", "before"))
        sample["routes"] = {}
        self.overrides["cycle-2", "before"] = sample
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), 2)
        self.assertTrue(result["cycles"][0]["passed"])
        self.assertFalse(result["cycles"][1]["passed"])

    def test_missing_second_cycle_snapshot_preserves_first_report(self):
        self.missing.add(("cycle-2", "before"))
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(len(result["cycles"]), 2)
        self.assertTrue(result["cycles"][0]["passed"])
        self.assertTrue(result["cycles"][1]["evidence_blockers"])

    def test_former_primary_backfill_is_a_recovery_gap(self):
        sample = self.overrides["cycle-2", "quiet_end"]
        sample["stores"]["0/2"]["work"]["placed_segment_shard_backfills"] = [[0]]
        report = self.verdict()
        self.assertFalse(report["passed"])
        self.assertEqual(report["cycles"][1]["fault"], "exercised")
        self.assertIn("0/2 outstanding work", report["cycles"][1]["blockers"]["quiet_end"])

    def test_retained_shard_change_fails(self):
        trial = real_load(root / "cycle-2", "scenario")["trial"]
        key = trial["retained"][0][0]
        sample = self.overrides["cycle-2", "quiet_end"]
        current = next(item for item in sample["shards"][key]
                       if item["node"] == 0 and item["index"] == 0)
        current["sha256"] = "ab" * 32
        report = self.verdict()
        self.assertFalse(report["passed"])
        self.assertIn(f"{key} missing or changed shard on replacement",
                      report["cycles"][1]["blockers"]["quiet_end"])

    def test_readmission_evidence_is_rechecked(self):
        report = deepcopy(real_load(root / "cycle-1", "readmission"))
        old = real_load(root / "cycle-1", "before")["nodes"]["0"]["lease_deadline_ms"]
        report["observations"][-1]["nodes"]["0"]["lease_deadline_ms"] = old
        self.overrides["cycle-1", "readmission"] = report
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn("node 0 readmission unconfirmed", result["boundary_blockers"])

    def test_replica_regression_after_readmission_fails(self):
        sample = deepcopy(real_load(root / "cycle-2", "before"))
        sample["stores"]["0/2"]["applied"][0] -= 1
        self.overrides["cycle-2", "before"] = sample
        report = self.verdict()
        self.assertFalse(report["passed"])
        self.assertIn("cycle-2-before", report["cross_cycle_log_blockers"])

    def test_undeclared_request_fails(self):
        run = deepcopy(real_load(root / "history-spare-cycles", "run"))
        run["observations"]["attempts"].pop()
        self.overrides["history-spare-cycles", "run"] = run
        report = self.verdict()
        self.assertFalse(report["passed"])
        self.assertTrue(report["attempt_correspondence_blockers"])

    def test_maintenance_traffic_during_quiet_interval_fails(self):
        sample = self.overrides["cycle-2", "quiet_end"]
        for point in ("metrics_start", "metrics"):
            sample[point]["request_start_total"] += 1
        report = self.verdict()
        self.assertFalse(report["passed"])
        self.assertIn("quiet_end", report["cycles"][1]["unexpected_traffic"])


if __name__ == "__main__":
    root = Path(sys.argv.pop(1))
    real_load = gate.load
    real_read_text = Path.read_text
    unittest.main()
