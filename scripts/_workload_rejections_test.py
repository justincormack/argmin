# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import json
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from _workload_rejections import capture, observe, verify


class RejectionTests(unittest.TestCase):
    def setUp(self):
        self.manifest = dict(dataset=dict(object_bytes=16))
        self.launch = dict(manifest=self.manifest, schedule=dict(mutation_run="a" * 32))
        self.report = dict(mutations=[
            dict(sequence=0, index=1, op="DELETE", request_id="A" * 16, error=None),
            dict(sequence=1, index=0, op="DELETE", request_id="B" * 16, error="SlowDown"),
            dict(sequence=2, index=1, op="PUT", request_id="C" * 16, error="SlowDown"),
        ])
        self.seeded = dict(index=0, request_id="D" * 16, state="live", marker=None, verified_bytes=16)
        self.absent = dict(index=1, request_id="E" * 16, state="absent")
        self.result = dict(run="a" * 32, manifest=self.manifest, reads=[self.seeded, self.absent])
        self.batch = dict(before_ns=10, after_ns=20, result=self.result)

    def check(self):
        return verify(dict(writer=self.launch), dict(writer=self.report), dict(writer=self.batch), 10, 20)

    def test_seeded_and_deleted_are_distinct(self):
        self.assertEqual(self.check(), (dict(expected=2, verified=2), set()))
        self.result["reads"] = [dict(self.absent, index=0), dict(self.seeded, index=1)]
        self.assertEqual(self.check(), (dict(expected=2, verified=0), {"rejected_generation_mismatch"}))

    def test_payload_corruption_is_distinct_from_unavailable_reads(self):
        self.result["reads"] = [dict(index=0, request_id="D" * 16, state="failed", error="PayloadMismatch"),
                                dict(index=1, request_id="E" * 16, state="failed", error="Timeout")]
        self.assertEqual(self.check(), (dict(expected=2, verified=0),
                                        {"rejected_payload_mismatch", "rejection_get_failed"}))

    def test_duplicate_request_and_missing_payload_evidence(self):
        self.absent["request_id"] = self.seeded["request_id"]
        del self.seeded["verified_bytes"]
        self.assertEqual(self.check(), (dict(expected=2, verified=0),
                                        {"incomplete_rejection_reads", "rejected_generation_mismatch"}))

    def test_latest_successful_overwrite_wins_in_sequence_order(self):
        self.report["mutations"] = [
            dict(sequence=2, index=0, op="DELETE", request_id="F" * 16, error="SlowDown"),
            dict(sequence=1, index=0, op="PUT", id="new", request_id="B" * 16, error=None),
            dict(sequence=0, index=0, op="PUT", id="old", request_id="A" * 16, error=None),
        ]
        self.result["reads"] = [dict(self.seeded, marker="new")]
        self.assertEqual(self.check(), (dict(expected=1, verified=1), set()))
        self.result["reads"][0]["marker"] = "old"
        self.assertIn("rejected_generation_mismatch", self.check()[1])

    def test_timeout_keeps_corruption_and_ignores_partial_line(self):
        def interrupt(command, *, stdout, **kwargs):
            header = dict(run=self.result["run"], manifest=self.manifest)
            bad = dict(index=0, request_id="D" * 16, state="failed", error="PayloadMismatch")
            for row in (header, bad):
                stdout.write(json.dumps(row).encode() + b"\n")
            stdout.write(b'{"index":1')
            raise subprocess.TimeoutExpired(command, 120)

        with patch("subprocess.run", side_effect=interrupt):
            self.batch = observe("client", "manifest", self.result["run"], [0, 1])
        self.assertEqual(self.batch["error"], "observation_timeout")
        self.assertEqual(len(self.batch["result"]["reads"]), 1)
        self.batch.update(before_ns=10, after_ns=20)
        self.assertEqual(self.check(), (dict(expected=2, verified=0),
                                        {"incomplete_rejection_reads", "rejected_payload_mismatch"}))

    def test_interrupted_batch_retains_success_and_requires_completion(self):
        self.batch["error"] = "observation_failed"
        self.assertEqual(self.check(), (dict(expected=2, verified=2), {"incomplete_rejection_reads"}))
        self.result["reads"].pop()
        self.assertEqual(self.check(), (dict(expected=2, verified=1), {"incomplete_rejection_reads"}))

    def test_failed_observer_keeps_other_client_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(output=Path(tmp), client="client")
            schedules = {name: (name, None) for name in ("reader", "writer", "failed")}
            launches = dict.fromkeys(schedules, self.launch)
            for name in schedules:
                report = dict(mutations=[]) if name == "reader" else self.report
                (args.output / f"{name}.json").write_text(json.dumps(report))
            def emit(command, *, stdout, **kwargs):
                if command[2] == "failed":
                    raise subprocess.TimeoutExpired(command, 120)
                header = dict(run=self.result["run"], manifest=self.manifest)
                for row in (header, *self.result["reads"]):
                    stdout.write(json.dumps(row).encode() + b"\n")

            with patch("subprocess.run", side_effect=emit) as observe:
                batches = capture(args, schedules, launches)
            self.assertEqual(observe.call_count, 2)
            self.assertEqual(json.loads(observe.call_args.kwargs["input"]), [0, 1])
            self.assertNotIn("reader", batches)
            self.assertEqual(batches["writer"]["result"], self.result)
            self.assertEqual(batches["failed"]["error"], "observation_timeout")
