# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Regress the leadership gate against a captured quiet and traffic pair."""

from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import _history_authority as authority
import _history_leadership as leadership
from _history_spare import PHASES, evaluate, load


class LeadershipGate(unittest.TestCase):
    def trial(self, mode):
        directory = root / f"history-1-{mode}" / "trial"
        self.snapshots = {p: load(directory, p) for p in PHASES}
        self.scenario = load(directory, "scenario")
        self.run = load(directory, "run")
        self.assertEqual(self.run["interventions"], load(directory, "interventions"))
        self.events = load(directory, "history")["events"]
        self.samples = [json.loads(line) for line in (directory / "transitions.jsonl").read_text().splitlines()]
        saved = load(directory, "result")
        self.processes = saved["participants"]
        baseline = self.verdict()
        self.assertEqual(baseline["fault"], "exercised")
        self.assertTrue(baseline["leadership"]["clock_confirmed"])
        self.assertTrue(baseline["activated_before_reads"])
        self.assertEqual(baseline["safety"], "legal")
        self.assertTrue(baseline["availability"])
        self.assertEqual(baseline["passed"], saved["passed"])
        self.assertEqual(baseline["passed"], baseline["historical_payload_placed"])
        if not baseline["historical_payload_placed"]:
            self.simulate_backfill()
        # Every negative test starts with a passing gate, including on hosts
        # where the original primary was lost and backfill actually stalled.
        self.assertTrue(self.verdict()["passed"], self.verdict()["blockers"])

    def simulate_backfill(self):
        key = self.scenario["trial"]["affected"]
        originals = self.snapshots["before"]["shards"][key]
        rows = {s["index"]: s["row"] for s in originals if s["row"]}
        for phase in ("quiet_end", "after_reads", "after_writes"):
            snapshot = self.snapshots[phase]
            primary = int(snapshot["routes"]["0"]["primary"])
            copies = []
            for item in originals:
                if item["sha256"]:
                    copies.append(dict(item, node=item["index"] + 1, row=None))
                    copies.append(dict(item, node=primary, row=rows[item["index"]],
                                       sha256=None, size=None, crc64_nvme=None))
            snapshot["shards"][key] = copies

    def setUp(self):
        self.trial("quiet")
        self.transfer, self.recovery = self.run["interventions"]
        self.pending, self.blocked, self.confirmed = [
            s for s in self.samples if s.get("stage", "").endswith("_confirmed")]
        self.leader = self.recovery["voter"]
        self.election = self.samples[self.samples.index(self.blocked) - 1]
        self.clock_poll = self.samples[self.samples.index(self.confirmed) - 1]

    def verdict(self):
        return evaluate(self.snapshots, self.scenario, self.run, self.events, self.processes, 0, self.samples)

    def rejected(self, fault="exercised"):
        result = self.verdict()
        self.assertFalse(result["passed"])
        self.assertFalse(result["converged_before_reads"])
        self.assertEqual(result["fault"], fault)
        return result

    def test_budget_starts_at_confirmation_and_elapsed_includes_fence(self):
        for mode in ("quiet", "traffic"):
            self.trial(mode)
            result = self.verdict()
            timing = result["leadership"]
            self.assertGreater(timing["end_to_end_ms"], result["observation_ms"])
            self.assertGreater(result["activation_ms"], timing["post_confirmation_activation_ms"])
            self.assertGreater(timing["transfer_to_confirmation_ms"], timing["fence_to_confirmation_ms"])
            duration = timing["post_confirmation_observation_ms"]
            self.assertGreater(result["observation_ms"], duration)
            self.scenario["budget"]["deadline_ms"] = int(duration) + 1
            self.assertTrue(self.verdict()["passed"])
            self.scenario["budget"]["deadline_ms"] -= 2
            self.assertIn("replacement deadline exceeded", self.rejected()["blockers"]["quiet_end"])

    def test_transfer_before_lease_expiry(self):
        self.pending["nodes"]["0"]["lease_deadline_ms"] = "1"
        self.rejected("unexercised")

    def test_spare_already_had_missing_shard(self):
        key = self.scenario["trial"]["affected"]
        items = self.pending["shards"][key]
        first = next(item for item in items if item["index"] == 0 and item["sha256"])
        items.append(dict(first, node=3))
        self.rejected("unexercised")

    def test_do_not_administer_unconfirmed_fence(self):
        self.blocked["diagnostic"] = "timeout"
        self.assert_no_clock_command()

    def test_do_not_administer_after_earlier_fence_violation(self):
        self.election.update(routes=self.pending["routes"], nodes=self.pending["nodes"], diagnostic=None)
        self.assert_no_clock_command()

    def assert_no_clock_command(self):
        recorded = []
        observations = iter([self.pending, self.pending, self.election, self.blocked])
        with (TemporaryDirectory() as tmp,
              patch.object(leadership, "command", return_value=self.transfer) as command,
              patch.object(leadership.time, "monotonic_ns", return_value=self.pending["start_ns"])):
            result = leadership.transfer(
                Path(tmp), "", self.snapshots["before"], self.snapshots["down"],
                self.scenario["budget"], lambda _: next(observations), recorded.append)
            self.assertIsNone(result)
            self.assertEqual(command.call_count, 1)
            self.assertEqual(load(Path(tmp), "interventions"), [self.transfer])
            self.assertEqual(recorded[-1]["stage"], "election_confirmed")

    def test_transfer_not_sent(self):
        self.transfer["exit_code"] = 1
        self.rejected("unexercised")

    def test_wrong_clock_blocker(self):
        self.blocked["voters"][self.leader]["blocked_reason"] = "None"
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_map_served_while_fenced_before_valid_refusal(self):
        self.election.update(routes=self.pending["routes"], nodes=self.pending["nodes"], diagnostic=None)
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_two_leaders_in_one_term_across_polls(self):
        voters = self.election["voters"]
        other = next(v for v in voters if v not in (self.leader, self.transfer["voter"]))
        voters[self.leader], voters[other] = voters[other], voters[self.leader]
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_two_leaders_in_one_poll(self):
        voters = self.election["voters"]
        voters[self.transfer["voter"]] = deepcopy(voters[self.leader])
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_no_leader_during_election(self):
        self.election["voters"][self.leader].update(
            local_raft_authority_leader="false", local_raft_authority_serving="false")
        self.election["diagnostic"] = "election underway"
        self.assertTrue(self.verdict()["passed"])

    def test_original_leader_still_serving_while_transfer_queued(self):
        self.election.update(voters=self.pending["voters"], routes=self.pending["routes"],
                             nodes=self.pending["nodes"], diagnostic=None)
        self.assertTrue(self.verdict()["passed"])

    def test_earlier_leader_established_despite_incomplete_poll(self):
        self.election["voters"][self.leader] = self.confirmed["voters"][self.leader]
        self.election["voters"][self.transfer["voter"]] = {}
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_high_water_regresses_across_terms(self):
        key = "committed_timestamp_high_water_ms"
        earlier = str(int(self.pending["voters"][self.transfer["voter"]][key]) - 1000)
        for sample in (self.election, self.blocked, self.clock_poll, self.confirmed):
            sample["voters"][self.leader][key] = earlier
        reply = leadership.fields(self.recovery["stdout"])
        reply[key] = earlier
        self.recovery["stdout"] = " ".join(f"{k}={v}" for k, v in reply.items())
        self.rejected()

    def test_high_water_regresses_before_confirmation(self):
        self.clock_poll["voters"][self.leader]["committed_timestamp_high_water_ms"] = "0"
        self.rejected()

    def test_prior_leader_high_water_regresses_before_transfer(self):
        self.pending["voters"][self.transfer["voter"]]["committed_timestamp_high_water_ms"] = "0"
        self.rejected()

    def test_high_water_regresses_in_admin_response(self):
        reply = leadership.fields(self.recovery["stdout"])
        reply["committed_timestamp_high_water_ms"] = "0"
        self.recovery["stdout"] = " ".join(f"{k}={v}" for k, v in reply.items())
        self.rejected()

    def test_high_water_regresses_then_recovers(self):
        self.samples[-1]["voters"][self.leader]["committed_timestamp_high_water_ms"] = "0"
        self.rejected()

    def test_high_water_regresses_during_validation(self):
        self.snapshots["after_writes"]["voters"][self.leader]["committed_timestamp_high_water_ms"] = "0"
        self.rejected()

    def test_lagging_follower_is_not_a_clock_regression(self):
        self.samples[-1]["voters"][self.transfer["voter"]]["committed_timestamp_high_water_ms"] = "0"
        self.assertTrue(self.verdict()["passed"])

    def activate_temporarily(self, sample):
        final = self.snapshots["quiet_end"]
        sample.update(routes=final["routes"], nodes=final["nodes"], diagnostic=None)
        following = self.samples[self.samples.index(sample) + 1]
        following.update(routes={}, nodes={}, diagnostic="unavailable")

    def test_active_at_confirmation_then_interrupted(self):
        self.activate_temporarily(self.confirmed)
        result = self.rejected()
        self.assertIsNone(result["leadership"]["post_confirmation_activation_ms"])
        self.assertLess(result["activation_ms"], result["sustained_activation_ms"])

    def test_active_during_clock_poll_then_interrupted(self):
        self.activate_temporarily(self.clock_poll)
        self.assertIsNone(self.rejected()["leadership"]["post_confirmation_activation_ms"])

    def test_first_activation_precedes_stable_routes(self):
        first = self.samples[self.samples.index(self.confirmed) + 1]
        self.activate_temporarily(first)
        result = self.verdict()
        self.assertTrue(result["passed"])
        self.assertLess(result["activation_ms"], result["sustained_activation_ms"])
        self.assertEqual(result["leadership"]["post_confirmation_activation_ms"],
                         (first["at_ns"] - self.confirmed["at_ns"]) / 1e6)

    def test_follower_disagrees(self):
        self.blocked["voters"][self.transfer["voter"]]["current_raft_term"] = "0"
        self.rejected("unexercised")

    def test_unrelated_runtime_map_error(self):
        self.blocked["diagnostic"] = "PG 0 has no serving primary"
        self.assertFalse(self.rejected()["leadership"]["fence_observed"])

    def test_recovery_before_blocker_snapshot(self):
        self.recovery["start_ns"] = self.blocked["at_ns"]
        self.assertFalse(self.rejected()["leadership"]["clock_confirmed"])

    def test_unreported_clock_recovery(self):
        self.run["interventions"].pop()
        self.rejected()

    def test_unexpected_second_intervention(self):
        self.run["interventions"].append(self.recovery)
        self.rejected()

    def test_wrong_recovery_target(self):
        self.recovery["voter"] = self.transfer["voter"]
        self.rejected()

    def test_failed_command(self):
        self.recovery["exit_code"] = 1
        self.rejected()

    def test_clock_generation_did_not_advance(self):
        self.blocked["voters"][self.leader]["generation"] = self.confirmed["voters"][self.leader]["generation"]
        self.rejected()

    def test_no_independent_confirmation(self):
        self.confirmed["voters"][self.leader]["established"] = "false"
        self.rejected()

    def assert_clock_unconfirmed(self):
        result = self.rejected()
        self.assertTrue(result["leadership"]["fence_observed"])
        self.assertFalse(result["leadership"]["clock_confirmed"])
        self.assertIsNone(result["leadership"]["post_confirmation_observation_ms"])

    def test_fenced_clock_poll_served_map_before_confirmation(self):
        self.clock_poll.update(voters=self.blocked["voters"], routes=self.pending["routes"],
                               nodes=self.pending["nodes"], diagnostic=None)
        self.assert_clock_unconfirmed()

    def test_clock_refusal_at_confirmation(self):
        self.confirmed.update(routes={}, nodes={}, diagnostic=self.blocked["diagnostic"])
        self.assert_clock_unconfirmed()

    def test_clock_refusal_after_confirmation(self):
        following = self.samples[self.samples.index(self.confirmed) + 1]
        following.update(routes={}, nodes={}, diagnostic=self.blocked["diagnostic"])
        self.assert_clock_unconfirmed()

    def test_committed_timestamp_regression_after_confirmation(self):
        following = self.samples[self.samples.index(self.confirmed) + 1]
        following.update(routes={}, nodes={}, diagnostic=(
            "control-plane runtime map is not ready: committed timestamp 999ms "
            "regressed below previous maximum 1001ms\n"))
        self.assert_clock_unconfirmed()

    def test_committed_timestamp_jump_after_confirmation(self):
        following = self.samples[self.samples.index(self.confirmed) + 1]
        following.update(routes={}, nodes={}, diagnostic=(
            "control-plane runtime map is not ready: committed timestamp 3601002ms "
            "is more than 3600000ms ahead of previous maximum 1001ms\n"))
        self.assert_clock_unconfirmed()

    def test_clock_refusal_class_survives_diagnostic_wording_change(self):
        with patch.object(authority.subprocess, "run") as query:
            query.return_value.returncode = 1
            query.return_value.stderr = "runtime_map_error=clock_refusal\nnew diagnostic wording\n"
            observation = authority.observe(Path("."), "argmin-s3")
        self.assertEqual(observation["runtime_map_error"], "clock_refusal")
        following = self.samples[self.samples.index(self.confirmed) + 1]
        following.update(observation, at_ns=following["at_ns"], voters=following["voters"])
        self.assert_clock_unconfirmed()

    def test_clock_refusal_during_validation(self):
        self.snapshots["after_writes"]["diagnostic"] = self.blocked["diagnostic"]
        self.assert_clock_unconfirmed()

    def test_clock_refusal_before_fresh_confirmation(self):
        self.clock_poll.update(routes={}, nodes={}, diagnostic=(
            "control-plane runtime map is not ready: control-plane authority clock "
            "is not established: Some(RaftLeadershipChanged)"))
        self.assert_clock_unconfirmed()

    def test_peering_does_not_contradict_clock_confirmation(self):
        epoch = self.pending["routes"]["0"]["epoch"]
        peering = ("control-plane runtime map is not ready: "
                   f"PG 0 has no serving primary in cluster epoch {epoch}")
        following = self.samples[self.samples.index(self.confirmed) + 1]
        for sample in (self.clock_poll, self.confirmed, following):
            sample.update(routes={}, nodes={}, diagnostic=peering)
        result = self.verdict()
        self.assertTrue(result["leadership"]["clock_confirmed"])
        self.assertTrue(result["passed"])

    def test_retry_missing_voter_without_serving_a_map(self):
        self.clock_poll["voters"][self.transfer["voter"]] = {}
        self.clock_poll.update(routes={}, nodes={}, diagnostic="timeout")
        self.assertTrue(self.verdict()["passed"])

    def test_supervisor_does_not_start_budget_after_contradictory_poll(self):
        invalid = dict(self.blocked, routes=self.pending["routes"], nodes=self.pending["nodes"],
                       diagnostic=None)
        observations = iter([self.pending, self.pending, self.election, self.blocked,
                             invalid, self.clock_poll, self.confirmed])
        recorded = []
        with (TemporaryDirectory() as tmp,
              patch.object(leadership, "command", side_effect=[self.transfer, self.recovery]),
              patch.object(leadership.time, "sleep"),
              patch.object(leadership.time, "monotonic_ns", return_value=self.pending["start_ns"])):
            origin = leadership.transfer(
                Path(tmp), "", self.snapshots["before"], self.snapshots["down"],
                self.scenario["budget"], lambda _: next(observations), recorded.append)
            self.assertIsNone(origin)
            self.assertEqual(load(Path(tmp), "interventions"), [self.transfer, self.recovery])
            self.assertEqual(recorded[-3]["stage"], "clock")

    def test_later_clock_change(self):
        self.samples[-1]["voters"][self.leader]["generation"] = "999"
        self.rejected()

    def test_lease_not_renewed(self):
        self.snapshots["quiet_end"]["nodes"]["1"]["lease_deadline_ms"] = self.pending["nodes"]["1"]["lease_deadline_ms"]
        self.rejected()

    def test_unrelated_route_error(self):
        self.run["route_probe"] = {"error": "timeout"}
        self.rejected()

    def test_probe_used_uncaptured_epoch(self):
        self.run["route_probe"]["previous_epoch"] -= 1
        self.rejected()

    def test_traffic_during_intervention(self):
        self.blocked["metrics_start"]["inflight_requests"] = 1
        self.rejected("unexercised")

    def test_loss_during_transfer(self):
        self.blocked["shards"].clear()
        self.rejected()


if __name__ == "__main__":
    root = Path(sys.argv.pop(1))
    unittest.main()
