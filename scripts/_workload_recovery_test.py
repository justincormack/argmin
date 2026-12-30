# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from contextlib import closing
from copy import deepcopy
from pathlib import Path
import io
import json
import runpy
import sqlite3
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from _workload import parse_metrics
from _workload_metrics import Frontend, Unavailable
from _workload_recovery import GAUGES, idle, snapshot, verify, wait_for_idle


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.probe = SimpleNamespace(paths=[], connections=[])
        for pg in range(2):
            path = Path(directory.name) / f"{pg}.db"
            db = sqlite3.connect(path, isolation_level=None)
            self.addCleanup(db.close)
            db.executescript("""
                CREATE TABLE metadata_command_replica_state
                    (singleton, cluster_epoch, applied_log_index, applied_log_hash);
                INSERT INTO metadata_command_replica_state VALUES (0, 1, 2, -1);
                CREATE TABLE metadata_command_pending_slot (id);
                CREATE TABLE bucket_write_reservations (id);
                CREATE TABLE object_generation_reservations (id);
                CREATE TABLE stream_uploads (id);
            """)
            self.probe.paths.append((path, path.stat()))
            self.probe.connections.append(db)
        self.metrics = dict.fromkeys(GAUGES, 0)
        self.clean = snapshot(self.probe, lambda: self.metrics)
        self.heads = [dict(epoch=1, index=2, hash=2**64-1) for _ in range(2)]
        self.start = dict(before_ns=3, recovery_timeout=1, heads=self.heads,
                          recovery=dict(self.clean, before_ns=1, after_ns=2))
        self.end = dict(before_ns=1_000_000_100, heads=self.heads,
                        recovery=dict(start_ns=10, attempts=1, first_busy=None,
                                      last=dict(self.clean, before_ns=11, after_ns=12),
                                      confirmation=dict(deepcopy(self.clean), before_ns=1_000_000_030,
                                                        after_ns=1_000_000_040)))

    def test_socket_contention_retries_with_the_original_deadline(self):
        frontend = Frontend.__new__(Frontend)
        frontend.source = {}
        frontend.read = Mock(side_effect=[Unavailable(), self.metrics])
        tail = time.monotonic_ns()
        stream = io.StringIO()
        wait = wait_for_idle(self.probe, None, 1, tail, frontend=frontend, stream=stream)
        self.assertEqual(frontend.read.call_args_list, [call(tail + 10**9)] * 2)
        self.assertEqual(set(wait), {"start_ns", "attempts"})
        self.assertEqual(wait["attempts"], 2)
        records = list(map(json.loads, stream.getvalue().splitlines()))
        self.assertEqual([r["ordinal"] for r in records], [1, 2])
        first = records[0]["sample"]
        self.assertEqual(first["scrape"]["status"], "unavailable")
        self.assertEqual(first["error"], "probe_failed")
        self.assertTrue(idle(records[1]["sample"]))

    def test_recovery_sample_is_optional_diagnostic_evidence(self):
        fields = dict(cluster_epoch=11, pg_id=1, log_index=63, in_progress=0,
                      awaiting_authorized_recovery=1, handoff_requested=0)
        metrics = parse_metrics("\n".join(f"metadata_command_recovery_sample_{k} {v}"
                                          for k, v in fields.items()))
        evidence = snapshot(self.probe, lambda: dict(self.metrics, **metrics,
                                                    metadata_command_recovery_flights_max=1))
        for key, value in fields.items():
            self.assertEqual(evidence["runtime"][f"metadata_command_recovery_sample_{key}"], value)
        self.assertFalse(idle(evidence))
        self.assertTrue(idle(self.clean))

    def test_all_recovery_sources_must_be_idle(self):
        self.assertTrue(idle(self.clean, self.heads))
        for table in ("metadata_command_pending_slot", "bucket_write_reservations",
                      "object_generation_reservations", "stream_uploads"):
            db = self.probe.connections[1]
            db.execute(f"INSERT INTO {table} VALUES (1)")
            self.assertFalse(idle(snapshot(self.probe, lambda: self.metrics)), table)
            db.execute(f"DELETE FROM {table}")
        for key in GAUGES:
            for bad in (None, 1, False):
                self.assertFalse(idle(dict(self.clean, runtime=dict(self.metrics, **{key: bad}))), key)

    def test_concurrent_change_invalidates_otherwise_empty_pass(self):
        def race():
            with closing(sqlite3.connect(self.probe.paths[0][0], isolation_level=None)) as other:
                other.execute("INSERT INTO bucket_write_reservations VALUES (1)")
            return self.metrics

        evidence = snapshot(self.probe, race)
        self.assertEqual(evidence["pgs"][0]["bucket_writes"], 0)
        self.assertFalse(idle(evidence))

    def test_recovery_flight_retires_after_minimum_tail(self):
        busy = dict(self.clean, runtime=dict(self.metrics, metadata_command_recovery_flights_max=1),
                    before_ns=11, after_ns=12)
        ready = dict(self.clean, before_ns=50_000_013, after_ns=50_000_014)
        with (patch("_workload_recovery.snapshot", side_effect=[busy, ready]),
              patch("time.monotonic_ns", return_value=10), patch("time.sleep")):
            wait = wait_for_idle(self.probe, None, 1, 10)
        self.end["recovery"].update(wait)
        summary, earliest, latest = verify(self.start, self.end, 10)
        self.assertEqual(summary, dict(status="idle", attempts=2, elapsed_us=50_000))
        self.assertEqual((earliest, latest), (50_000_014, 1_000_000_030))
        self.end["recovery"]["first_busy"] = None
        self.assertEqual(verify(self.start, self.end, 10)[0]["status"], "invalid")

    def test_first_retry_requires_activity_or_explicit_probe_failure(self):
        wait = self.end["recovery"]
        wait.update(attempts=2, last=dict(self.clean, before_ns=20, after_ns=21))
        times = dict(before_ns=11, after_ns=12)
        busy = dict(self.clean, **times, runtime=dict(self.metrics, inflight_requests=1))
        for invalid in (times, dict(busy, pgs=[]), dict(busy, pgs=busy["pgs"][:1]),
                        dict(busy, runtime={"inflight_requests": 1}), dict(self.clean, **times),
                        dict(busy, error="probe_failed"), dict(times, error="other")):
            wait["first_busy"] = invalid
            self.assertEqual(verify(self.start, self.end, 10)[0]["status"], "invalid")
        failure = snapshot(self.probe, lambda: {})
        self.assertEqual(failure["error"], "probe_failed")
        for valid in (busy, dict(failure, **times)):
            wait["first_busy"] = valid
            self.assertEqual(verify(self.start, self.end, 10)[0]["status"], "idle")

    def test_delayed_first_probe_consumes_live_and_replay_budget(self):
        delay = 10_000_000_000
        wait = self.end["recovery"]
        wait["start_ns"] += delay
        self.end["before_ns"] += delay
        for key in ("last", "confirmation"):
            for field in ("before_ns", "after_ns"):
                wait[key][field] += delay
        summary = verify(self.start, self.end, 10)[0]
        self.assertEqual(summary, dict(status="timeout", attempts=1, elapsed_us=10_000_000))
        busy = dict(wait["last"], runtime=dict(self.metrics, inflight_requests=1))
        with (patch("_workload_recovery.snapshot", side_effect=[busy]),
              patch("time.monotonic_ns", return_value=wait["start_ns"]), patch("time.sleep") as sleep):
            result = wait_for_idle(self.probe, None, 1, 10)
        self.assertEqual(result["attempts"], 1)
        sleep.assert_not_called()

    def test_sparse_collector_wakes_on_exit_and_tail_expiry(self):
        collect = runpy.run_path(str(Path(__file__).with_name("collect-workload")))["collect"]
        now = 0
        client = Mock(returncode=0)
        client.poll.side_effect = lambda: None if now < 2_000_000_000 else 0

        def wait(timeout=None):
            nonlocal now
            if timeout is not None:
                self.assertEqual(timeout, 30)
                now = 2_000_000_000

        def sleep(seconds):
            nonlocal now
            now += round(seconds * 10**9)

        client.wait.side_effect = wait
        history = Mock()
        server = dict(identity="1:42")
        args = SimpleNamespace(output=self.probe.paths[0][0].parent, interval_ms=60000,
                               audit_publications=1, verify_overwrites=None, control_writer=None, client="test")
        with (patch.dict(collect.__globals__, record_history=Mock(return_value=history),
                         sample=Mock(return_value=dict(server=server, metrics={"ok": 1}))),
              patch("subprocess.Popen", return_value=client), patch("ssl.create_default_context"),
              patch("time.monotonic_ns", side_effect=lambda: now), patch("time.sleep", side_effect=sleep)):
            collect(args, None, dict(foreground=("manifest", "schedule")), server)
        history.assert_called_with(2_000_000_000)
        self.assertEqual(now, 3_000_000_000)

    def test_database_write_between_passes_invalidates_confirmation(self):
        end = deepcopy(self.end)
        pg = end["recovery"]["confirmation"]["pgs"][0]
        pg["version"] += 1
        pg["version_after"] += 1
        self.assertEqual(verify(self.start, end, 10)[0]["status"], "unconfirmed")

    def test_late_idle_cannot_hide_timeout(self):
        self.end["recovery"]["last"]["after_ns"] = 1_000_000_011
        self.assertEqual(verify(self.start, self.end, 10)[0]["status"], "timeout")

    def test_mismatched_or_incomplete_evidence(self):
        for field in ("last", "confirmation"):
            for change in (dict(pg=0), dict(index=3), dict(hash=0), dict(epoch=2), dict(streams=1)):
                end = deepcopy(self.end)
                end["recovery"][field]["pgs"][1].update(change)
                self.assertEqual(verify(self.start, end, 10)[0]["status"], "unconfirmed")
            end = deepcopy(self.end)
            end["recovery"][field]["pgs"].pop()
            self.assertEqual(verify(self.start, end, 10)[0]["status"], "unconfirmed")
        self.assertEqual(verify(self.start, self.end, 11)[0]["status"], "invalid")
        del self.end["recovery"]["confirmation"]
        self.assertEqual(verify(self.start, self.end, 10)[0]["status"], "invalid")
