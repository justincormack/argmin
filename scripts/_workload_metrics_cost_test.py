# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from copy import deepcopy
from pathlib import Path
import unittest
from unittest.mock import patch

from _workload_metrics_cost import (DEPLOYMENTS, FIXTURES, ROLES, compare, completion_rates,
                                    phase_metrics, read, source_for, validate_samples)
from _workload_recovery import GAUGES


class MetricsCost(unittest.TestCase):
    def setUp(self):
        self.roles = dict(frontend="15:123", storage="16:123", control="17:234")
        self.source = dict(host="grey1", server=self.roles["frontend"], path="/obs/fe-1.sock",
                           device=1, inode=22, uid=123, capture="a"*32, schema="/v1/metrics",
                           boot_id="00000000-0000-0000-0000-000000000001")
        self.samples = []
        for i in range(1, 5):
            stamp = i*10**9
            scrape = dict(source=self.source, status="ok", before_ns=stamp+100, after_ns=stamp+2100)
            item = dict(mode="scrape", roles=self.roles, cpu_us=dict.fromkeys(ROLES, i*1234),
                        source=self.source, gauges=dict.fromkeys(GAUGES, 0), scrape=scrape)
            self.samples.append(dict(mono_us=stamp//1000, duration_us=300, metrics_cost=item, roots=[0, 0]))

    def validate(self, rows, mode="scrape"):
        validate_samples(rows, mode, None if mode == "disabled" else self.source, self.roles,
                         dict.fromkeys(ROLES, 100), dict.fromkeys(ROLES, 5000))

    def test_scrape_frequency_role_cpu_and_failures(self):
        item = self.samples[2]["metrics_cost"]
        item["scrape"]["status"] = "unavailable"
        item["gauges"] = {}
        self.validate(self.samples)
        cpu, scrapes = phase_metrics(self.samples)
        self.assertEqual(cpu, dict.fromkeys(ROLES, 1.234))
        self.assertEqual(scrapes["attempts"], 4)
        self.assertEqual(scrapes["errors"], dict(unavailable=1))
        self.assertEqual(scrapes["hz"], 1.0)
        self.assertEqual(scrapes["latency_us"]["p99"], 2)

    def test_controls_exclude_scrapes(self):
        for mode in ("enabled", "disabled"):
            rows = deepcopy(self.samples)
            for row in rows:
                item = row["metrics_cost"]
                item["mode"] = mode
                if mode == "disabled":
                    del item["source"]
            with self.assertRaises(ValueError):
                self.validate(rows, mode)
            for row in rows:
                del row["metrics_cost"]["scrape"], row["metrics_cost"]["gauges"]
            self.validate(rows, mode)
            self.assertEqual(phase_metrics(rows)[1]["attempts"], 0)

    def test_continuity_applies_to_all_rows(self):
        for key, value in (("cpu_us", dict.fromkeys(ROLES, 0)), ("cpu_us", dict.fromkeys(ROLES, 5001)),
                           ("cpu_us", dict(frontend=3)), ("roles", dict(self.roles, storage="7:1")),
                           ("source", dict(self.source, inode=2)), ("gauges", {}), ("mode", "enabled")):
            rows = deepcopy(self.samples)
            rows[2]["metrics_cost"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.validate(rows)
        for key, value in (("after_ns", 3_000_500_000), ("before_ns", 0), ("status", "invalid"),
                           ("source", dict(self.source, capture="b"*32))):
            rows = deepcopy(self.samples)
            rows[2]["metrics_cost"]["scrape"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.validate(rows)
        for rows in (self.samples[:1], self.samples[:1]+self.samples[2:], self.samples[::-1]):
            with self.assertRaises(ValueError):
                self.validate(rows)

    def test_listener_is_bound_to_the_recovery_process(self):
        summary = dict(hosts=[dict(host="grey1")], metrics_cost=dict(sources=[self.source], socket_root="/obs"))
        recovery = dict(source=dict(self.source, capture="c"*32))
        summary["publication_audit"] = dict(version=4, openings=[dict(recovery=recovery)])
        self.assertEqual(source_for(summary, 0, "scrape", self.roles), self.source)
        for key in ("server", "host", "schema", "path", "inode", "boot_id"):
            recovery["source"] = dict(self.source, **{key: "different"})
            with self.subTest(key=key), self.assertRaises(ValueError):
                source_for(summary, 0, "scrape", self.roles)

    def test_success_rate_counts_completions_in_their_actual_window(self):
        schedule = dict(sample_ms=1000, phases=[dict(name="pressure", duration_ms=2000),
                                                dict(name="drain", duration_ms=1000)])
        bins = [dict(offset_ms=i*1000, completed=n, failed=f)
                for i, (n, f) in enumerate([(5, 1), (4, 0), (2, 0)])]
        self.assertEqual(dict(completion_rates(schedule, bins)), dict(pressure=4, drain=2))
        for bad in (bins[:-1], bins[::-1], [dict(bins[0], failed=6), *bins[1:]]):
            with self.assertRaises(ValueError):
                dict(completion_rates(schedule, bad))

    def test_paired_deployments_require_matching_hosts_build_and_dataset(self):
        data = read(FIXTURES / "multihost-dataset.json")
        order = [name for trials in DEPLOYMENTS.values() for name in trials]

        def fixture(path):
            if path.name != "summary.json":
                return data
            arm = path.parent.name
            group = path.parent.parent.name
            summary = dict(hosts=[1, 2, 3], endpoints=[1, 2, 3], cluster_id=group, cluster_sha256=group,
                           storage=dict(pg_count=16), client_sha256="client", tolerance_us=10_000,
                           server_sha256="audit" if group == "audit-cluster" else "plain",
                           plan=dict(dataset=data, members=[1, 2, 3]), roles_before=[{}]*3,
                           max_inflight_requests=1 if constrained and group == "off1-cluster" else "default",
                           metrics_cost=dict(sources=[None]*3), start_unix_us=order.index(arm)*10**6,
                           schedule=dict(phases=[dict(duration_ms=1000)], mutation_run=arm))
            if arm.startswith(("fixed", "recovery")):
                summary["publication_audit"] = dict(decoder_sha256="decoder")
            if arm == "fixed-2":
                summary.update(change)
            return summary

        with patch("_workload_metrics_cost.trial", return_value={}), patch("_workload_metrics_cost.read", fixture):
            change = {}
            constrained = True
            with self.assertRaisesRegex(ValueError, "configuration"):
                compare(Path("."))
            constrained = False
            self.assertEqual(len(compare(Path("."))), 12)
            for change in (dict(max_inflight_requests=None), dict(max_inflight_requests=True),
                           dict(client_sha256="other"), dict(server_sha256="other"),
                           dict(plan=dict(dataset=data, members=[3, 2, 1])), dict(hosts=[1, 3, 2]),
                           dict(start_unix_us=0), dict(publication_audit=dict(decoder_sha256="new")),
                           dict(schedule=dict(mutation_run="fixed-1"))):
                with self.assertRaises(ValueError):
                    compare(Path("."))
