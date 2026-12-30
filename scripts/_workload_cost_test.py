# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
from unittest.mock import patch
import unittest

from _workload_cost import FIXTURES, compare, check_cpu_counters, phase_cpu_rates, read
from _workload_regression import generator_cpu_seconds, phase_samples
from _workload_remote import decoder_ticks


class AuditCost(unittest.TestCase):
    def setUp(self):
        self.rows = [dict(mono_us=i * 1_000_000, unix_us=i * 1_000_000, duration_us=1000,
                          observer_cpu_ns=i * 3_000_000, decoder_ticks=i) for i in range(5)]

    def test_use_only_whole_intervals_and_host_clock_frequency(self):
        self.rows[0]["decoder_ticks"] = self.rows[-1]["decoder_ticks"] = None
        rows = phase_samples(self.rows, 0, 4_000_000, 100)
        self.assertEqual(len(rows), 3)
        phases = [dict(name="read", duration_ms=4000)]
        rates = dict(phase_cpu_rates(self.rows, phases, 0, 100, 250, True))
        self.assertEqual(rates["read"], dict(observer=3, decoder=4))
        with self.assertRaises(ValueError):
            check_cpu_counters(rows, False)
        control = [dict(r, decoder_ticks=None) for r in rows]
        rates = dict(phase_cpu_rates(control, phases, 0, 100, 250, False))
        self.assertEqual(rates["read"], dict(observer=3, decoder=0))

    def test_reject_missing_counter_and_intermediate_reset(self):
        for key in ("observer_cpu_ns", "decoder_ticks"):
            for bad in (None, 0):
                rows = self.rows.copy()
                rows[2] = dict(rows[2], **{key: bad})
                with self.assertRaises(ValueError):
                    check_cpu_counters(rows, True)

    def test_reject_counter_reset_between_valid_phases(self):
        phases = [dict(name=name, duration_ms=3000) for name in ("write-20", "write-60")]
        for key in ("observer_cpu_ns", "decoder_ticks"):
            for reset in (3, 4):  # On the excluded boundary or the next phase's first sample.
                rows = [dict(mono_us=i * 1_000_000, unix_us=i * 1_000_000, duration_us=1000,
                             observer_cpu_ns=i, decoder_ticks=i) for i in range(1, 6)]
                for row in rows[reset-1:]:
                    row[key] -= reset
                with self.assertRaisesRegex(ValueError, key):
                    dict(phase_cpu_rates(rows, phases, 0, 100, 100, True))

    def test_generator_cpu_seconds(self):
        for value in (0, 1, 0.25):
            self.assertEqual(generator_cpu_seconds(value), value)
        for value in (-10, None, True, "1", float("inf"), float("-inf"), float("nan")):
            with self.assertRaises(ValueError):
                generator_cpu_seconds(value)

    def test_decoder_user_and_system_time(self):
        with patch.object(Path, "read_text", return_value="23 (decode ) logs) S " +
                          "0 " * 10 + "5 6 7 8"):
            self.assertEqual(decoder_ticks(23), 11)
        with patch.object(Path, "read_text", side_effect=FileNotFoundError):
            self.assertIsNone(decoder_ticks(23))

    def test_matched_controls(self):
        dataset = read(FIXTURES / "multihost-dataset.json")

        def summary(path):
            if path.name != "summary.json":
                return dataset
            group = path.parent.parent.name
            name = path.parent.name
            order = ["plain-1", "tagged-1", "tagged-2", "plain-2",
                     "instrumented-1", "audit-1", "audit-2", "instrumented-2"]
            result = dict(hosts=[1, 2, 3], endpoints=[1, 2, 3], cluster_id=group, storage={},
                          cluster_sha256=group, server_sha256=group, client_sha256="client",
                          plan=dict(dataset=dataset, members=[1, 2, 3]), roles_before=[],
                          schedule=dict(phases=[dict(duration_ms=10)], mutation_run=name),
                          publication_audit=dict(decoder_sha256="decoder"),
                          start_unix_us=order.index(name) * 10000, tolerance_us=100)
            if name == "audit-2":
                result.update(change)
            return result

        with patch("_workload_cost.measure", return_value={}), patch("_workload_cost.read", summary):
            change = {}
            self.assertEqual(len(compare(Path("."))), 8)
            for change in (dict(client_sha256="other"), dict(server_sha256="other"),
                           dict(plan=dict(dataset=dataset, members=[3, 2, 1])),
                           dict(start_unix_us=0), dict(publication_audit=dict(decoder_sha256="other")),
                           dict(schedule=dict(mutation_run="audit-1"))):
                with self.assertRaises(ValueError):
                    compare(Path("."))
