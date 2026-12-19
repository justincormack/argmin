# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Check a captured spare pair, including runs with a historical backfill gap."""

from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import _history_spare as spare
from _history_spare import PHASES, evaluate, load
from _history_storage import crc64_nvme, shard_evidence


class ShardChecksums(unittest.TestCase):
    def test_nvme_check_value(self):
        self.assertEqual(crc64_nvme(b"123456789"), 0xAE8B14860A799888)

    def test_corrupt_parity_at_first_collection(self):
        route = dict(primary=1, acting_set=[3, 1, 2], epoch=34)
        okh = bytes(16)
        with TemporaryDirectory() as tmp:
            def collect():
                items = list(shard_evidence(Path(tmp), 3, okh, 1, 0, 34, 2, 1, owners=spare.LIVE))
                first = dict(routes={"0": route}, shards={"fresh": items})
                return spare.placed(first, items, "fresh", 0, route)

            for node in spare.LIVE:
                pg = Path(tmp) / f"storage-node-{node:04}/pg-0000"
                pg.mkdir(parents=True)
                db = sqlite3.connect(pg / "metadata.db")
                with db:
                    db.execute("CREATE TABLE shards(shard_key, status, data_size, crc64_nvme)")
                    if node == 1:
                        for index in range(3):
                            shard = okh + (1).to_bytes(8, "big") + bytes([index])
                            db.execute("INSERT INTO shards VALUES (?, 0, 9, ?)",
                                       (shard, 0xAE8B14860A799888 - (1 << 64)))
                db.close()
                name = (okh + (1).to_bytes(8, "big") + bytes([node - 1])).hex()
                path = pg / "shards" / name[:2] / name
                path.parent.mkdir(parents=True)
                path.write_bytes(b"123456789")
            self.assertTrue(collect())
            # Node 3 holds parity. Both systematic files are still readable.
            path.write_bytes(b"123456788")
            self.assertFalse(collect())


class SpareGate(unittest.TestCase):
    def setUp(self):
        self.trial("quiet")

    def trial(self, mode):
        directory = root / f"history-1-{mode}" / "trial"
        self.snapshots = {phase: load(directory, phase) for phase in PHASES}
        self.samples = [json.loads(line) for line in (directory / "transitions.jsonl").read_text().splitlines()]
        self.scenario = load(directory, "scenario")
        self.keys = self.scenario["trial"]
        self.run = load(directory, "run")
        self.events = load(directory, "history")["events"]
        saved = load(directory, "result")
        self.processes = saved["participants"]
        baseline = self.verdict()
        self.assertTrue(baseline["activated_before_reads"])
        self.assertEqual(baseline["fault"], "exercised")
        self.assertTrue(baseline["availability"])
        self.assertEqual(baseline["safety"], "legal")
        self.assertEqual(baseline["passed"], saved["passed"])
        self.assertEqual(baseline["passed"], baseline["historical_payload_placed"])

    def verdict(self):
        return evaluate(self.snapshots, self.scenario, self.run, self.events, self.processes, 0, self.samples)

    def test_replacement_uses_segment_epoch_and_active_shards(self):
        original = self.snapshots["before"]
        closed = self.snapshots["quiet_end"]
        key = self.keys["affected"]
        route = closed["routes"]["0"]
        self.assertGreater(int(route["epoch"]), int(original["routes"]["0"]["epoch"]))
        self.assertTrue(any(item["node"] == 0 for item in closed["shards"][key]))
        self.assertTrue(spare.placed(original, closed["shards"][key], key, 0, route))

        changed = deepcopy(closed["shards"][key])
        active = next(item for item in changed if item["node"] == 3 and item["index"] == 2)
        active["sha256"] = "00" * 32
        self.assertFalse(spare.placed(original, changed, key, 0, route))

        changed = deepcopy(closed["shards"][key])
        active = next(item for item in changed if item["node"] == 3 and item["index"] == 2)
        active["epoch"] = int(route["epoch"])
        self.assertFalse(spare.placed(original, changed, key, 0, route))

    def test_fresh_post_replacement_write_rejects_historical_epoch(self):
        key = self.keys["affected_after"]
        sample = self.snapshots["after_writes"]
        for store in sample["stores"].values():
            for row in store["segments"]:
                if row[0] == key:
                    row[4] = 1
        for shard in sample["shards"][key]:
            shard["epoch"] = 1
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertIn(f"{key} missing or changed shard on expected placement",
                      result["blockers"]["after_writes"])

    def test_returned_node_requires_new_incarnation_and_lease(self):
        before = self.snapshots["before"]
        previous = deepcopy(self.snapshots["after_writes"])

        def assess(observations, last=None, pre_restart=previous):
            stopped = [self.snapshots[phase] for phase in PHASES[1:3]]
            stopped.extend(self.samples)
            stopped.extend(self.snapshots[phase] for phase in PHASES[3:-1])
            stopped.append(pre_restart)
            return spare.assess_readmission(before, stopped, pre_restart,
                                            observations, last or observations[-1])

        final = deepcopy(previous)
        final["participants"]["storage0"] = dict(pid=before["participants"]["storage0"]["pid"] + 1,
                                                   alive=True)
        final["nodes"]["0"]["incarnation"] = str(int(before["nodes"]["0"]["incarnation"]) + 1)
        final["nodes"]["0"]["lease_deadline_ms"] = "9999999999999"
        for route in final["routes"].values():
            route["epoch"] = str(int(route["epoch"]) + 2)
        self.assertEqual(assess([final])["classification"], "readmitted_unplaced")
        for mutation in (lambda s: s["nodes"]["0"].update(incarnation=before["nodes"]["0"]["incarnation"]),
                         lambda s: s["nodes"]["0"].update(lease_deadline_ms="-"),
                         lambda s: s["metrics"].update(request_start_total=previous["metrics"]["request_start_total"] + 1),
                         lambda s: s["routes"]["0"].update(acting_set=[0, 1, 2]),
                         lambda s: s["participants"]["storage0"].update(alive=False),
                         lambda s: s["participants"]["frontend"].update(alive=False)):
            sample = deepcopy(final)
            mutation(sample)
            self.assertEqual(assess([sample])["classification"], "unconfirmed")
        intermediate = deepcopy(final)
        intermediate["routes"]["0"]["acting_set"] = [0, 1, 2]
        self.assertEqual(assess([intermediate, final])["classification"], "unconfirmed")
        peering = deepcopy(final)
        peering["routes"] = {}
        peering["diagnostic"] = "runtime map unavailable while PGs peer"
        report = assess([peering, final])
        self.assertEqual(report["classification"], "readmitted_unplaced")
        self.assertEqual(report["unavailable_map_polls"], 1)
        peering["runtime_map_error"] = "clock_refusal"
        self.assertEqual(assess([peering, final])["classification"], "unconfirmed")

        expired = deepcopy(final)
        expired["nodes"]["0"]["lease_deadline_ms"] = before["nodes"]["0"]["lease_deadline_ms"]
        self.assertFalse(assess([expired])["lease_restored"])
        self.assertEqual(assess([expired])["classification"], "unconfirmed")

        high = deepcopy(final)
        high["nodes"]["0"]["incarnation"] = "3"
        self.assertFalse(assess([high, final])["readmission_incarnation_monotonic"])
        self.assertEqual(assess([high, final])["classification"], "unconfirmed")
        pre_restart = deepcopy(previous)
        pre_restart["nodes"]["0"]["incarnation"] = final["nodes"]["0"]["incarnation"]
        self.assertFalse(assess([final], pre_restart=pre_restart)["stopped_incarnation_consistent"])

        for change in (lambda s: s["routes"]["0"].update(primary="0"),
                       lambda s: s["routes"]["0"].update(epoch="1"),
                       lambda s: s["routes"].pop("0"),
                       lambda s: s["nodes"].pop("0")):
            sample = deepcopy(final)
            change(sample)
            self.assertFalse(assess([sample])["placement_membership_unchanged"])

        earlier = deepcopy(final)
        earlier["routes"] = {pg: dict(route, epoch=str(int(route["epoch"]) + 1))
                             for pg, route in earlier["routes"].items()}
        self.assertFalse(assess([earlier, final])["placement_membership_unchanged"])

        regressed = deepcopy(final)
        leader = spare.authority(regressed)["leader"]
        regressed["voters"][leader]["committed_timestamp_high_water_ms"] = "1"
        self.assertIsNotNone(assess([regressed, final])["leadership_error"])
        self.assertEqual(assess([regressed, final])["classification"], "unconfirmed")

        transition = next(sample for sample in self.samples
                          if len(sample["routes"]) == 8 and "0" in sample["nodes"])
        original = deepcopy(transition)
        transition["nodes"]["0"]["incarnation"] = final["nodes"]["0"]["incarnation"]
        self.assertFalse(assess([final])["stopped_incarnation_consistent"])
        transition["nodes"] = deepcopy(original["nodes"])
        transition["nodes"].pop("0")
        self.assertFalse(assess([final])["stopped_incarnation_consistent"])
        transition["nodes"] = original["nodes"]
        leader = spare.authority(transition)["leader"]
        transition["voters"][leader]["committed_timestamp_high_water_ms"] = "1"
        self.assertIsNotNone(assess([final])["leadership_error"])
        transition["voters"] = original["voters"]

        no_baseline = deepcopy(previous)
        no_baseline["routes"] = {}
        no_baseline["nodes"] = {}
        report = assess([final], pre_restart=no_baseline)
        self.assertEqual(report["classification"], "unconfirmed")
        self.assertFalse(report["pre_restart_map_coherent"])
        self.assertFalse(report["placement_membership_unchanged"])

    def unexercised(self):
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(result["fault"], "unexercised")

    def gap(self):
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertEqual(result["fault"], "exercised")
        self.assertFalse(result["converged_before_reads"])
        return result

    def test_stop_not_observed(self):
        self.snapshots["down"]["participants"]["storage0"]["alive"] = True
        self.unexercised()

    def test_expiring_lease_does_not_undo_an_observed_stop(self):
        for mode in ("quiet", "traffic"):
            with self.subTest(mode=mode):
                self.trial(mode)
                baseline = self.verdict()
                # Do not move a later authority epoch ahead of the PUT. Expire
                # the lease in place, then take the first peering observation.
                if self.snapshots["down"]["nodes"]:
                    self.snapshots["down"]["nodes"]["0"]["lease_deadline_ms"] = "-"
                peering = dict(routes={}, nodes={}, diagnostic="map unavailable")
                for index, sample in enumerate(self.samples):
                    if not sample["routes"]:
                        peering = sample
                        self.samples = self.samples[index + 1:]
                        break
                for name in ("routes", "nodes", "diagnostic"):
                    self.snapshots["outage"][name] = peering[name]
                result = self.verdict()
                self.assertEqual(result["fault"], "exercised")
                self.assertTrue(result["transient_observations"]["down"])
                self.assertTrue(result["transient_observations"]["outage"])
                self.assertTrue(result["activated_before_reads"])
                self.assertEqual(result["passed"], baseline["passed"])
                self.assertEqual(result["blockers"], baseline["blockers"])
                if mode == "traffic":
                    self.assertTrue(result["independent_write_placed_during_outage"])
                    self.run["observations"]["coverage"]["met"] = False
                    self.run["recorder_passed"] = False
                    failed = self.verdict()
                    self.assertEqual(failed["fault"], "exercised")
                    self.assertFalse(failed["availability"])
                    self.assertFalse(failed["passed"])

    def test_expiry_cannot_hide_missing_data(self):
        self.trial("traffic")
        self.snapshots["outage"]["routes"] = {}
        del self.snapshots["outage"]["shards"][self.keys["independent_write"]]
        self.assertFalse(self.gap()["independent_write_placed_during_outage"])

    def set_write_epoch(self, epoch):
        key = self.keys["independent_write"]
        for phase in ("outage", "quiet_end", "after_reads", "after_writes"):
            for item in self.snapshots[phase]["shards"][key]:
                item["epoch"] = epoch
            for store in self.snapshots[phase]["stores"].values():
                for segment in store["segments"]:
                    if segment[0] == key:
                        segment[4] = epoch

    def test_write_outside_authority_bounds(self):
        self.trial("traffic")
        before = spare.authority_epoch(self.snapshots["before"])
        upper = spare.authority_epoch(self.snapshots["outage"])
        if upper is None:
            upper = spare.authority_epoch(self.snapshots["quiet_end"])
        for epoch in (before - 1, upper + 1, 999):
            with self.subTest(epoch=epoch):
                self.set_write_epoch(epoch)
                self.assertFalse(self.gap()["independent_write_placed_during_outage"])

    def test_write_before_down_observation(self):
        self.trial("traffic")
        before = spare.authority_epoch(self.snapshots["before"])
        self.set_write_epoch(before)
        for phase in ("down", "outage"):
            for route in self.snapshots[phase]["routes"].values():
                route["epoch"] = str(before + 1)
        self.assertFalse(self.gap()["independent_write_placed_during_outage"])

    def test_unavailable_outage_map_still_bounds_write(self):
        self.trial("traffic")
        before = (spare.authority_epoch(self.snapshots["down"])
                  or spare.authority_epoch(self.snapshots["before"]))
        self.snapshots["outage"].update(routes={}, nodes={}, diagnostic="map unavailable")
        # Supply the next observed bound after an unobserved intermediate epoch.
        self.samples = [s for s in self.samples if (spare.authority_epoch(s) or 0) >= before + 2]
        self.set_write_epoch(before + 1)
        self.assertTrue(self.verdict()["independent_write_placed_during_outage"])
        self.set_write_epoch(spare.authority_epoch(self.samples[0]) + 1)
        self.assertFalse(self.gap()["independent_write_placed_during_outage"])
        self.snapshots["outage"]["diagnostic"] = f"PG 0 has no serving primary in cluster epoch {before}"
        self.set_write_epoch(before + 1)
        self.assertFalse(self.gap()["independent_write_placed_during_outage"])

    def test_observer_waits_for_recovery_obligations(self):
        # Isolate obligations from the known historical placement gap.
        clean = self.snapshots["quiet_end"]
        queued, durable, completing = (deepcopy(clean) for _ in range(3))
        queued["metrics"]["shard_backfill_queue_depth"] = 1
        durable["stores"]["0/3"]["work"]["placed_segment_shard_backfills"] = [[0]]
        completing["metrics"]["shard_backfill_shards_written_total"] += 1
        first = self.samples[-1]
        with (TemporaryDirectory() as tmp,
              patch.object(spare, "load", side_effect=lambda _, name: self.snapshots[name]),
              patch.object(spare, "observe", return_value=first),
              patch.object(spare, "snapshot", side_effect=[queued, durable, completing, clean]),
              patch.object(spare, "placed", return_value=True),
              patch.object(spare.time, "sleep"),
              patch.object(spare.time, "monotonic_ns", return_value=first["at_ns"])):
            self.scenario["budget"].update(settle_ms=0, deadline_ms=180000)
            closed = spare.observe_replacement(Path(tmp), "", "", self.scenario, 143, [])
            self.assertIs(closed, clean)
            lines = (Path(tmp) / "transitions.jsonl").read_text().splitlines()
            retries = [json.loads(line) for line in lines[1:]]
            for sample in retries:
                self.assertEqual(sample["stores"], {k: {"applied": v["applied"]}
                                                     for k, v in clean["stores"].items()})
            issues = [sample["blockers"] for sample in retries]
            self.assertEqual(issues, [["shard_backfill_queue_depth"], ["0/3 outstanding work"],
                                      ["maintenance counters changed during snapshot"]])

    def add_retry(self):
        closed = self.snapshots["quiet_end"]
        retry = deepcopy(self.samples[-1])
        retry["at_ns"] = (retry["at_ns"] + closed["at_ns"]) // 2
        retry["blockers"] = ["replicas disagree"]
        retry["stores"] = {k: {"applied": v["applied"].copy()} for k, v in closed["stores"].items()}
        self.samples.append(retry)
        return retry["stores"]

    def test_retry_regresses_then_recovers(self):
        self.add_retry()["3/1"]["applied"][1] -= 1
        issues = self.gap()["blockers"]["quiet_end"]
        self.assertTrue(any("3/1 applied log regressed" in problem for problem in issues))

    def test_retry_conflicting_fingerprint_then_recovers(self):
        for field in (2, 3):
            with self.subTest(field=field):
                self.add_retry()["3/1"]["applied"][field] ^= 1
                issues = self.gap()["blockers"]["quiet_end"]
                self.assertTrue(any("3/1 conflicting log hash or state digest" in p for p in issues))
                self.samples.pop()

    def test_retry_with_lagging_spare_can_catch_up(self):
        baseline = self.verdict()
        # Keep the spare at its outage position in the first disk observation.
        # Once it has advanced, returning to that position is a regression.
        first = next((s for s in self.samples if "stores" in s), None)
        stores = first["stores"] if first else self.add_retry()
        stores["0/3"]["applied"] = self.snapshots["outage"]["stores"]["0/3"]["applied"]
        result = self.verdict()
        self.assertEqual(result["blockers"], baseline["blockers"])
        self.assertEqual(result["passed"], baseline["passed"])

    def test_retry_without_applied_evidence(self):
        del self.add_retry()["3/1"]
        issues = self.gap()["blockers"]["quiet_end"]
        self.assertTrue(any("3/1 missing applied log evidence" in p for p in issues))

    def test_authority_disagrees_mid_recovery(self):
        self.samples[len(self.samples) // 2]["voters"]["103"]["current_raft_term"] = "99"
        self.unexercised()

    def test_same_leader_new_term(self):
        for clock in self.samples[-1]["voters"].values():
            clock["current_raft_term"] = "99"
            if clock["local_raft_authority_leader"] == "true":
                clock["bound_raft_term"] = "99"
        self.unexercised()

    def test_clock_intervention(self):
        self.run["interventions"].append("reestablish-authority-clock")
        self.unexercised()

    def test_clock_generation_changed(self):
        leader = self.verdict()["authority"]["leader"]
        self.snapshots["after_reads"]["voters"][leader]["generation"] = "99"
        self.unexercised()

    def test_unexpected_read(self):
        self.snapshots["quiet_end"]["metrics_start"]["request_start_total"] += 1
        self.unexercised()

    def test_traffic_outside_boundary(self):
        self.trial("traffic")
        self.assertEqual(len(self.verdict()["outage_attempts"]), 4)
        self.run["phase_barriers"]["prepared"]["released_ns"] += 100_000_000
        self.unexercised()

    def test_victim_never_held_a_shard(self):
        items = self.snapshots["before"]["shards"][self.keys["affected"]]
        for item in items:
            if item["node"] == 0:
                item["sha256"] = None
        self.unexercised()

    def test_unaffected_placement_changed(self):
        self.snapshots["before"]["routes"]["7"]["acting_set"] = [0, 1, 2]
        self.unexercised()

    def test_only_target_pg_replaced(self):
        self.snapshots["quiet_end"]["routes"]["4"]["acting_set"] = [0, 3, 2]
        self.assertFalse(self.gap()["activated_before_reads"])

    def test_no_sustained_activation_observed(self):
        self.samples = self.samples[-1:]
        self.assertFalse(self.gap()["activated_before_reads"])

    def test_late_closing_snapshot(self):
        self.snapshots["quiet_end"]["end_ns"] += 120_000_000_000
        self.assertIn("replacement deadline exceeded", self.gap()["blockers"]["quiet_end"])

    def test_retained_placement_and_empty_queues_insufficient(self):
        key = self.keys["affected"]
        self.snapshots["quiet_end"]["shards"][key] = self.snapshots["before"]["shards"][key]
        result = self.gap()
        self.assertTrue(result["activated_before_reads"])
        self.assertFalse(result["historical_payload_placed"])

    def test_independent_write_changes_after_outage(self):
        self.trial("traffic")
        key = self.keys["independent_write"]
        for phase in ("quiet_end", "after_reads", "after_writes"):
            for item in self.snapshots[phase]["shards"][key]:
                if item["sha256"]:
                    item["sha256"] = "0" * 64
        result = self.gap()
        self.assertTrue(result["independent_write_placed_during_outage"])
        self.assertTrue(any(key in message for message in result["blockers"]["quiet_end"]))

    def test_new_write_on_old_placement(self):
        key = self.keys["affected_after"]
        for item in self.snapshots["after_writes"]["shards"][key]:
            if item["node"] == 3:
                item["node"] = 0
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertTrue(any(key in message for message in result["blockers"]["after_writes"]))

    def test_new_write_missing_or_invalid_parity_checksum(self):
        key = self.keys["affected_after"]
        items = self.snapshots["after_writes"]["shards"][key]
        parity = next(item for item in items if item["index"] == 2 and item["sha256"])
        checksum = parity.pop("crc64_nvme")
        for value in (None, checksum ^ 1):
            if value is not None:
                parity["crc64_nvme"] = value
            result = self.verdict()
            self.assertFalse(result["passed"])
            self.assertTrue(any(key in message for message in result["blockers"]["after_writes"]))

    def test_read_assisted_discovery(self):
        self.snapshots["after_reads"]["metrics"]["shard_backfill_shards_written_total"] += 1
        self.assertEqual(self.gap()["read_assistance"], "unresolved")

    def test_delayed_work(self):
        self.snapshots["after_writes"]["metrics"]["shard_repair_queue_depth"] += 1
        self.assertEqual(self.gap()["read_assistance"], "unresolved")

    def test_final_participant_failure(self):
        self.processes["103"]["alive"] = False
        result = self.verdict()
        self.assertFalse(result["participants_ok"])
        self.assertFalse(result["passed"])


if __name__ == "__main__":
    root = Path(sys.argv.pop(1))
    unittest.main()
