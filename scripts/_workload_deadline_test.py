# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import asyncio
import io
import json
from pathlib import Path
import runpy
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import _workload_deadline as clock
from _workload_deadline import NS
from _workload_remote import Recovery


class DeadlineTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.hosts = [dict(machine=f"host-{i}") for i in range(3)]
        self.before = [dict(host, remote_ns=i*100*NS, send_ns=0, receipt_ns=0, boot=f"boot-{i}")
                       for i, host in enumerate(self.hosts)]
        self.audit = dict(version=3, policy=clock.POLICY, before=self.before, tail_seconds=2,
                          recovery_timeout=1)
        self.launch = dict(hosts=self.hosts, start_unix_us=10_000_000, tolerance_us=10_000,
                           schedule=dict(mutation_run="run"),
                           plan=dict(members=[{}, {}]), publication_audit=self.audit, issues=[])
        self.events = [dict(host, phase="exit", client=f"client-{i}", run="run", status=i,
                            exited_ns=(100*i+t)*NS, receipt_ns=t*NS+1)
                       for i, (host, t) in enumerate(zip(self.hosts, (1, 3)))]
        for i, event in enumerate(self.events):
            self.save(f"exit-{i}", event)

    def save(self, name, item):
        (self.directory / f"{name}.json").write_text(json.dumps(item))

    def test_exact_window_and_ambiguous_finish(self):
        exits = [(NS, NS), (3*NS, 3*NS)]
        for anchor in self.before:
            window = clock.window(anchor, exits, 2, 1, ppm=0)
            self.assertEqual(window, dict(tail_ns=anchor["remote_ns"]+5*NS,
                                          deadline_ns=anchor["remote_ns"]+6*NS))
        start = (5*NS, 5*NS)
        for finish, status in [((6*NS, 6*NS), "idle"), ((6*NS-1, 6*NS+1), "uncertain"),
                               ((7*NS, 7*NS), "timeout")]:
            self.assertEqual(clock.classify(exits, start, finish, 2, 1), status)
        self.assertEqual(clock.classify(exits, (5*NS-1, 5*NS), start, 2, 1), "uncertain")
        self.assertEqual(clock.classify(exits, (4*NS, 4*NS), start, 2, 1), "early")

    def test_agent_only_sleeps_remaining_tail_and_retains_late_sample(self):
        for receipt in (4*NS, 7*NS):
            agent = Recovery.__new__(Recovery)
            agent.probe, agent.seconds = None, 1
            observed = max(receipt, 5*NS)
            sample = dict(before_ns=observed, after_ns=observed+1)
            agent.frontend = SimpleNamespace(snapshot=lambda probe, deadline: sample)
            with (patch("time.monotonic_ns", side_effect=[receipt, observed, observed+2]),
                  patch("time.sleep") as sleep, patch("sys.stdout", new_callable=io.StringIO) as out,
                  patch("_workload_recovery.idle", return_value=True)):
                agent.recover(dict(tail_ns=5*NS, deadline_ns=6*NS), receipt)
            if receipt == 4*NS:
                sleep.assert_called_once_with(1)
            else:
                sleep.assert_not_called()
            self.assertEqual(json.loads(out.getvalue()), dict(ordinal=1, sample=sample))
            self.assertEqual(agent.wait["start_ns"], observed)

    def test_coordinator_waits_for_all_hosts_and_replay_rejects_receipt_origin(self):
        close = runpy.run_path(str(Path(__file__).with_name("multihost-workload")))["close_histories"]
        expected = clock.derive(self.launch, self.events)[1]
        before = self.before
        sent = []

        class Agent:
            def __init__(self, i):
                self.i = i

            async def call(self, command, **params):
                if command == "recover":
                    sent.append((self.i, params["window"]))
                if command == "finish_history":
                    return dict(rows=[])
                return dict(phase=command, after_ns=before[self.i]["remote_ns"]+7*NS+1)

            async def monotonic(self):
                anchor = before[self.i]
                return dict(anchor, send_ns=9*NS, receipt_ns=9*NS, remote_ns=anchor["remote_ns"]+9*NS)

        args = SimpleNamespace(output=self.directory, audit_publications=2)
        with patch("time.monotonic_ns", return_value=7*NS):
            asyncio.run(close(args, self.launch, [Agent(i) for i in range(3)]))
        self.assertEqual(sorted(sent), list(enumerate(expected)))
        observations = []
        report = dict(elapsed_us=1000, timeline=dict(start_unix_us=10_000_000, start_uncertainty_us=1))
        for i, anchor in enumerate(before):
            received = anchor["remote_ns"]+7*NS
            event = None
            if i < 2:
                event = dict(self.events[i])
                event.pop("receipt_ns")
                self.save(f"client-{i}", dict(receipt_ns=7*NS, status=i, report=report))
            observations.append(dict(observations=dict(exit=event, received_ns=received,
                                     recovery=dict(start_ns=received, confirmation=dict(before_ns=received+7)),
                                     read_window=dict(before_ns=received+2, after_ns=received+5),
                                     recorded_ns=received+10, window=expected[i])))

        def replay():
            issues = set()
            clocks = clock.replay(self.launch, self.directory, observations, issues)
            return issues, clocks

        issues, clocks = replay()
        self.assertFalse(issues)
        for anchor, exits, timing in clocks:
            late = clock.bounds(anchor, timing["completed_ns"])
            self.assertEqual(clock.classify(exits, late, late, 2, 1), "timeout")
        # Both copies of the earlier generator's exit agree, and moving
        # them does not change the common deadline set by generator one.
        forged = dict(self.events[0], exited_ns=1_000_000)
        self.save("exit-0", forged)
        observations[0]["observations"]["exit"]["exited_ns"] = forged["exited_ns"]
        self.assertIn("invalid_generator_timing", replay()[0])
        self.save("exit-0", self.events[0])
        observations[0]["observations"]["exit"]["exited_ns"] = self.events[0]["exited_ns"]
        # Delay only delivery to the host with no generator.
        for i in range(2):
            self.save(f"client-{i}", dict(receipt_ns=4*NS, status=i, report=report))
        for i, replica in enumerate(observations):
            timing = clock.read(self.directory, f"timing-{i}")
            timing.update(send_ns=4*NS)
            if i != 2:
                obs = replica["observations"]
                obs["received_ns"] -= 3*NS
                obs["recovery"]["start_ns"] = expected[i]["tail_ns"]
                timing.update(completed_ns=expected[i]["tail_ns"]+1)
            self.save(f"timing-{i}", timing)
        issues, clocks = replay()
        self.assertFalse(issues)
        for i, (anchor, exits, timing) in enumerate(clocks):
            probe = clock.bounds(anchor, timing["completed_ns"])
            self.assertEqual(clock.classify(exits, probe, probe, 2, 1), "timeout" if i == 2 else "idle")
        timing["window"]["tail_ns"] = timing["completed_ns"] + 2*NS
        observations[2]["observations"]["window"] = timing["window"]
        self.save("timing-2", timing)
        self.assertIn("invalid_replica_timing", replay()[0])
        (self.directory / "exit-1.json").unlink()
        self.assertIn("invalid_generator_timing", replay()[0])

    def test_non_final_generator_exit_must_accommodate_schedule_and_elapsed_time(self):
        anchor = self.before[0]
        report = dict(elapsed_us=4_000_119, timeline=dict(start_unix_us=10_000_000, start_uncertainty_us=1))
        self.audit.update(version=4, launch_clock=dict(before_ns=0, after_ns=100, unix_us=5_000_000,
                                                      lead_seconds=5))
        # Enough time for execution alone is insufficient when dispatch was scheduled later.
        for elapsed in (1_000_000, 4*NS, 8*NS):
            with self.assertRaises(ValueError):
                clock.check_execution(self.launch, anchor, dict(exited_ns=elapsed), report)
        clock.check_execution(self.launch, anchor, dict(exited_ns=9*NS), report)
        del self.audit["launch_clock"]
        self.audit["version"] = 3
        with self.assertRaises(ValueError):
            clock.check_execution(self.launch, anchor, dict(exited_ns=4*NS), report)
        clock.check_execution(self.launch, anchor, dict(exited_ns=5*NS), report)

    def test_barriers_require_feasible_order_across_all_hosts(self):
        clocks, evidence = [], []
        for anchor in self.before:
            base = anchor["remote_ns"]
            after = dict(anchor, remote_ns=base+10*NS, send_ns=10*NS, receipt_ns=10*NS)
            timing = dict(after=after, completed_ns=base+4*NS, ack_ns=4*NS)
            clocks.append((anchor, [], timing))
            evidence.append(dict(observations=dict(
                read_window=dict(before_ns=base+5*NS, after_ns=base+6*NS),
                recovery=dict(confirmation=dict(before_ns=base+7*NS)))))
        for version in (3, 4):
            if version == 4:
                for _, _, timing in clocks:
                    timing.update(verify_send_ns=5*NS, verify_ack_ns=6*NS, confirm_send_ns=7*NS)
            self.assertTrue(clock.valid_barriers(clocks, evidence, version))
            clocks[2][2]["ack_ns"] = 6*NS+94_000_000
            self.assertFalse(clock.valid_barriers(clocks, evidence, version))
            clocks[2][2]["ack_ns"] = 4*NS
            window = evidence[0]["observations"]["read_window"]
            window["after_ns"] = 8*NS
            evidence[0]["observations"]["recovery"]["confirmation"]["before_ns"] = 9*NS
            self.assertFalse(clock.valid_barriers(clocks, evidence, version))
            window["after_ns"] = 6*NS
            evidence[0]["observations"]["recovery"]["confirmation"]["before_ns"] = 7*NS
        # All remote intervals are plausible individually, but one receipt
        # postdates another host's confirmation command.
        clocks[2][2]["verify_ack_ns"] = 7*NS+1
        clocks[2][2]["confirm_send_ns"] = 7*NS+2
        self.assertFalse(clock.valid_barriers(clocks, evidence, 4))

    def test_rejects_wrong_exit_and_unbounded_clocks(self):
        for change in (dict(run="another"), dict(machine="host-1"), dict(client="client-1"),
                       dict(receipt_ns=1), dict(exited_ns=-1)):
            with self.assertRaises(ValueError):
                clock.derive(self.launch, [dict(self.events[0], **change), self.events[1]])
        self.before[2]["receipt_ns"] = 100_000_000
        with self.assertRaises(ValueError):
            clock.derive(self.launch, self.events)
