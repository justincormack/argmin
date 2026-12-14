# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Check the fault gate against in-memory changes to a successful UAT pair."""

from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import _history_storage as storage
from _history_storage import PHASES, evaluate, load


class StorageGate(unittest.TestCase):
    def setUp(self):
        self.trial("quiet")

    def trial(self, mode):
        directory = root / f"history-1-{mode}"
        self.snapshots = {phase: load(directory, phase) for phase in PHASES}
        self.scenario = load(directory, "scenario")
        self.run = load(directory, "run")
        self.events = load(directory, "history")["events"]
        self.processes = load(directory, "result")["participants"]
        self.assertTrue(self.verdict()["passed"])

    def verdict(self):
        return evaluate(self.snapshots, self.scenario, self.run, self.events, self.processes, 0)

    def unexercised(self):
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(result["fault"], "unexercised")

    def recovery_failure(self):
        result = self.verdict()
        self.assertEqual(result["fault"], "exercised")
        self.assertFalse(result["passed"])
        self.assertFalse(result["converged_before_reads"])
        return result

    def test_quiet_read(self):
        self.snapshots["outage"]["metrics"]["request_start_total"] += 1
        self.unexercised()

    def test_missed_stop(self):
        self.snapshots["down"]["participants"]["storage2"]["alive"] = True
        self.unexercised()

    def test_traffic_outside_boundary(self):
        self.trial("traffic")
        self.assertEqual(len(self.verdict()["outage_attempts"]), 4)
        self.run["phase_barriers"]["prepared"]["released_ns"] += 100_000_000
        self.unexercised()

    def test_absent_affected_shard(self):
        key = self.scenario["trial"]["affected"]
        for item in self.snapshots["before"]["shards"][key]:
            if item["node"] == 2:
                item["sha256"] = None
        self.unexercised()

    def test_control_uses_victim(self):
        self.snapshots["before"]["routes"]["2"]["acting_set"] = [0, 2]
        self.unexercised()

    def test_control_write_only_visible_after_restart(self):
        self.trial("traffic")
        del self.snapshots["outage"]["shards"][self.scenario["trial"]["independent_write"]]
        result = self.verdict()
        self.assertEqual(result["fault"], "exercised")
        self.assertFalse(result["passed"])

    def test_both_outage_write_copies_change_at_restart(self):
        self.trial("traffic")
        key = self.scenario["trial"]["independent_write"]
        for phase in ("returned", "quiet_end", "after_reads", "after_writes"):
            for item in self.snapshots[phase]["shards"][key]:
                if item["sha256"]:
                    item["sha256"] = "ab" * 32
        result = self.recovery_failure()
        self.assertIn(f"{key} shard evidence changed", result["blockers"]["returned"])

    def test_validation_must_read_the_outage_write(self):
        self.trial("traffic")
        trial = self.scenario["trial"]
        ids = self.verdict()["validation_attempts"]
        reads = [event for event in self.events if event["event"] == "invoke"
                 and event["id"] in ids and event["key"] == trial["independent_write"]]
        self.assertEqual([event["request"]["method"] for event in reads], ["GET"])
        reads[0]["key"] = trial["control"]
        self.recovery_failure()

    def test_shard_missing_temporarily(self):
        key = self.scenario["trial"]["affected"]
        for phase in ("down", "outage", "returned"):
            with self.subTest(phase=phase):
                shards = self.snapshots[phase]["shards"]
                shards[key] = [item for item in shards[key] if item["node"] != 2]
                result = self.recovery_failure()
                self.assertIn(f"{key} incomplete placement", result["blockers"][phase])
                shards[key] = self.snapshots["before"]["shards"][key]

    def test_agreeing_replicas_lose_outage_commands(self):
        self.trial("traffic")
        for phase in ("quiet_end", "after_reads"):
            for store in ("3/0", "3/1"):
                old = self.snapshots["down"]["stores"][store]["applied"]
                self.snapshots[phase]["stores"][store]["applied"] = old
        self.recovery_failure()

    def test_replica_can_lag_before_convergence(self):
        self.trial("traffic")
        lagging = self.snapshots["outage"]["stores"]["3/1"]
        lagging["applied"] = self.snapshots["down"]["stores"]["3/1"]["applied"]
        result = self.verdict()
        self.assertTrue(result["blockers"]["outage"])
        self.assertTrue(result["passed"])

    def test_same_log_position_requires_same_hash_and_digest(self):
        for field in (2, 3):
            with self.subTest(field=field):
                self.trial("quiet")
                for store in ("3/0", "3/1"):
                    self.snapshots["returned"]["stores"][store]["applied"][field] ^= 1
                self.recovery_failure()

    def test_index_reset_requires_new_epoch(self):
        for store in ("3/0", "3/1"):
            applied = self.snapshots["returned"]["stores"][store]["applied"]
            applied[0] -= 1
        self.recovery_failure()

    def test_new_epoch_allows_index_reset(self):
        for store in ("3/0", "3/1"):
            epoch, index, *_ = self.snapshots["after_reads"]["stores"][store]["applied"]
            self.assertGreater(index, 0)
            self.snapshots["after_writes"]["stores"][store]["applied"] = [epoch + 1, 0, 0, 0]
        self.assertTrue(self.verdict()["passed"])

    def test_different_disk(self):
        self.snapshots["returned"]["disk"][1] += 1
        self.unexercised()

    def test_stale_serving_map(self):
        for key in ("diagnostics", "routes"):
            self.snapshots["quiet_end"][key] = self.snapshots["before"][key]
        result = self.verdict()
        self.assertEqual(result["fault"], "exercised")
        self.assertFalse(result["converged_before_reads"])
        self.assertFalse(result["passed"])

    def test_late_recovery(self):
        self.snapshots["quiet_end"]["end_ns"] += 20_000_000_000
        result = self.verdict()
        self.assertEqual(result["fault"], "exercised")
        self.assertFalse(result["converged_before_reads"])
        self.assertFalse(result["passed"])

    def test_work_clears_only_after_reads(self):
        self.snapshots["quiet_end"]["stores"]["0/2"]["work"]["placed_segment_shard_repairs"] = [[0]]
        result = self.verdict()
        self.assertEqual(result["fault"], "exercised")
        self.assertEqual(result["read_assistance"], "unresolved")
        self.assertFalse(result["passed"])

    def test_validation_work_completed_between_snapshots(self):
        for counter in ("shard_repair_shards_rewritten_total", "shard_backfill_shards_written_total"):
            with self.subTest(counter=counter):
                self.trial("quiet")
                for phase in ("after_reads", "after_writes"):
                    for sample in storage.SAMPLES:
                        self.snapshots[phase][sample][counter] += 1
                result = self.recovery_failure()
                self.assertEqual(result["read_assistance"], "unresolved")
                self.assertEqual(result["validation_read_changes"][counter], 1)
                self.assertFalse(result["snapshot_maintenance_changes"])

    def test_delayed_repair_cannot_be_attributed(self):
        counter = "shard_repair_shards_rewritten_total"
        for sample in storage.SAMPLES:
            self.snapshots["after_writes"][sample][counter] += 1
        result = self.recovery_failure()
        self.assertEqual(result["read_assistance"], "unresolved")
        self.assertEqual(result["validation_read_changes"][counter], 0)
        self.assertEqual(result["post_validation_changes"][counter], 1)
        self.assertFalse(result["snapshot_maintenance_changes"])

    def test_repair_finishes_during_final_disk_scan(self):
        final = self.snapshots["after_writes"]
        counters = final["metrics"].copy()
        counter = "shard_repair_shards_rewritten_total"

        def scan(root, trial):
            # The claim is already gone when its database is read.
            counters[counter] += 1
            return final["stores"], final["shards"], final["disk"]

        with (patch.object(storage, "participants", return_value=final["participants"]),
              patch.object(storage, "sample_metrics", side_effect=lambda endpoint: counters.copy()),
              patch.object(storage, "control_snapshot", return_value=(final["diagnostics"], final["routes"])),
              patch.object(storage, "disk_snapshot", side_effect=scan)):
            self.snapshots["after_writes"] = storage.snapshot(
                root / "history-1-quiet", "endpoint", "binary", "socket", final["stop_status"])
        result = self.recovery_failure()
        self.assertEqual(result["snapshot_maintenance_changes"]["after_writes"][counter], 1)
        self.assertEqual(result["read_assistance"], "unresolved")
        self.assertFalse(result["post_validation_pending"])

    def test_progress_during_return_snapshot_invalidates_observation(self):
        counter = "shard_backfill_shards_written_total"
        self.snapshots["returned"]["metrics"][counter] += 1
        for phase in ("quiet_end", "after_reads", "after_writes"):
            for sample in storage.SAMPLES:
                self.snapshots[phase][sample][counter] += 1
        result = self.recovery_failure()
        self.assertEqual(result["snapshot_maintenance_changes"]["returned"][counter], 1)
        self.assertEqual(result["read_assistance"], "no change observed")

    def test_delayed_durable_shard_work(self):
        for table in ("placed_segment_shard_repairs", "placed_segment_shard_backfills"):
            with self.subTest(table=table):
                self.trial("quiet")
                stores = self.snapshots["after_writes"]["stores"]
                key = self.scenario["trial"]["affected"]
                segment = next(row for row in stores["1/0"]["segments"] if row[0] == key)
                fields = [1, 0, None] if table == "placed_segment_shard_repairs" else [segment[4], None]
                stores["0/2"]["work"][table] = [[0, segment[1], segment[2], *fields]]
                result = self.recovery_failure()
                self.assertEqual(result["read_assistance"], "unresolved")
                self.assertIn(f"0/2 {table}", result["post_validation_pending"])

    def test_delayed_queue_at_either_sample(self):
        for queue in ("shard_repair_queue_depth", "shard_backfill_queue_depth"):
            for sample in storage.SAMPLES:
                with self.subTest(queue=queue, sample=sample):
                    self.trial("quiet")
                    self.snapshots["after_writes"][sample][queue] += 1
                    result = self.recovery_failure()
                    self.assertEqual(result["read_assistance"], "unresolved")
                    self.assertIn(queue, result["post_validation_pending"])

    def test_unrelated_cleanup_blocks_pass_without_implying_read_assistance(self):
        self.snapshots["after_writes"]["metrics"]["object_payload_reclaim_queue_depth"] += 1
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(result["converged_before_reads"])
        self.assertEqual(result["read_assistance"], "no change observed")

    def test_final_participant_failure(self):
        self.processes["authority"]["alive"] = False
        result = self.verdict()
        self.assertFalse(result["participants_ok"])
        self.assertFalse(result["passed"])


if __name__ == "__main__":
    root = Path(sys.argv.pop(1))
    unittest.main()
