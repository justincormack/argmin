# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from copy import deepcopy
from pathlib import Path
import json
import tempfile
from unittest.mock import patch
import unittest

from _workload_distributed import sample_digest
from _workload_remote import trace_counts
from _workload_regression import (check_drain, check_operations, compare, host_window,
                                  load_observations, profile_result, read, remaining, trials, violations)


class Regression(unittest.TestCase):
    def setUp(self):
        self.recipe = read(Path(__file__).parent / "fixtures/workload/regression.json")
        self.recipe["profiles"] = ["mixed"]

    def test_protocol_replays_and_reserves_idle_drain(self):
        self.assertEqual(list(trials(self.recipe)), list(trials(self.recipe)))
        step, repeat, soak = list(trials(self.recipe))
        self.assertEqual(step[1], repeat[1])
        self.assertEqual([p["arrivals"] for p in step[1]["phases"]], [100, 200, 600, 1200, 1800, 200, 0])
        self.assertEqual(soak[1]["phases"][1]["duration_ms"], 120000)
        self.assertEqual(soak[1]["phases"][-1]["arrivals"], 0)
        for override in (dict(repeats=1), dict(profiles=["../mixed"]), dict(rates=[10, 10])):
            with self.assertRaises(ValueError):
                list(trials(dict(self.recipe, **override)))

    def test_confirm_high_rate_without_replaying_stress(self):
        self.recipe["soak_only_rate"] = 120
        [(name, spec)] = list(trials(self.recipe))
        self.assertEqual(name, "mixed-soak")
        self.assertEqual([p["arrivals"] for p in spec["phases"]], [100, 14400, 0])
        row = compare(self.experiment("a"), self.experiment("b"))["comparisons"][0]["candidate"]
        self.assertEqual(row["soak_rate"], 120)
        self.assertTrue(row["soak_confirmed"])
        self.assertIsNone(row["recovered_and_drained"])
        self.recipe["soak_only_rate"] = 42
        with self.assertRaises(ValueError):
            list(trials(self.recipe))

    def samples(self):
        return [dict(unix_us=1000000*i, mono_us=1000000*i, duration_us=100, roots=[i, 0],
                     disk=[0]*9+[200*i], cpu=[i, 0, 0, 9*i, 0], rx_bytes=10*i, tx_bytes=i)
                for i in range(12)]

    def window(self, samples):
        return host_window(samples, 2, 0, 10000000, 10000)

    def test_only_whole_intervals_and_terminal_pair(self):
        samples = self.samples()
        h = self.window(samples)
        self.assertEqual((h["first_roots"], h["last_roots"], h["growth"]), (1, 9, 5))
        self.assertEqual(h["rx_bytes"], 80)
        self.assertEqual(h["peak_device_busy_pct"], 20)
        self.assertAlmostEqual(h["peak_cpu_pct"], 10)
        samples[9]["roots"] = [0, 0]
        self.assertFalse(self.window(samples)["final_pair_clear"])
        samples[8]["roots"] = [0, 0]
        self.assertTrue(self.window(samples)["final_pair_clear"])

    def test_clear_host_cannot_replace_an_undrained_replica(self):
        hosts = [dict(machine=f"grey{i}") for i in range(3)]
        roles = [{role: dict(identity=i) for role in ("frontend", "control", "storage")}
                 for i in range(3)]
        summary = dict(hosts=hosts, endpoints=["a", "b", "c"], storage=dict(pg_count=2),
                       before=hosts, after=hosts, roles_before=roles, roles_after=roles,
                       start_unix_us=0, tolerance_us=10000, cluster_sha256="cluster", sample_sha256={})
        schedule = dict(phases=[dict(duration_ms=10000)])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = [root / f"host-{i}.json" for i in range(3)]
            for i, host in enumerate(hosts):
                rows = self.samples()
                for row in rows:
                    row["roots"] = [0 if i == 1 else 1, i if i == 2 else 0]
                summary["sample_sha256"][host["machine"]] = sample_digest(rows)
                files[i].write_text(json.dumps(dict(host, cluster_sha256="cluster",
                                                    start_unix_us=0, samples=rows)))

            samples = load_observations(root, summary, schedule)
            stats = dict(hosts=[self.window(rows) for rows in samples])
            check_drain(stats, samples, 0, 10000000, 0, 10000)
            self.assertEqual(stats["violations"], ["undrained"])

            original = read(files[0])
            clear = read(files[1])
            for bad in (clear, clear["samples"], dict(original, start_unix_us=1),
                        dict(original, cluster_sha256="other")):
                files[0].write_text(json.dumps(bad))
                with self.assertRaisesRegex(ValueError, "observer identity"):
                    load_observations(root, summary, schedule)
            files[0].write_text(json.dumps(dict(original, samples=clear["samples"])))
            with self.assertRaisesRegex(ValueError, "sample digest mismatch"):
                load_observations(root, summary, schedule)

    def test_missing_samples_clock_or_counter_reset(self):
        samples = self.samples()
        for missing in (1, 4, 9):
            with self.assertRaises(ValueError):
                self.window(samples[:missing]+samples[missing+1:])
        for key, value in (("roots", [0]), ("rx_bytes", 0), ("mono_us", 3999999), ("duration_us", 800000)):
            rows = self.samples()
            rows[5][key] = value
            with self.assertRaises(ValueError):
                self.window(rows)

    def test_resume_keeps_failed_trials_and_rejects_gaps(self):
        planned = list(trials(self.recipe))
        name, config = planned[0]
        plan = {"cluster_id": "a"}
        with tempfile.TemporaryDirectory() as tmp, patch("_workload_regression.trial_result") as check:
            root = Path(tmp)
            (root / name).mkdir()
            (root / (name+".json")).write_text(json.dumps(config))
            with self.assertRaises(ValueError):
                remaining(root, self.recipe, plan)
            (root / name / "summary.json").write_text(json.dumps(dict(plan=plan, failed=1)))
            self.assertEqual(remaining(root, self.recipe, plan), planned[1:])
            check.assert_called_once_with(root / name, self.recipe, config)
            with self.assertRaises(ValueError):
                remaining(root, self.recipe, {})
            (root / planned[2][0]).mkdir()
            with self.assertRaises(ValueError):
                remaining(root, self.recipe, plan)

    def test_drain_requires_two_clears_after_last_response_and_last_debt(self):
        samples = self.samples()
        for row in samples:
            row["roots"] = [0, 0]
        samples[7]["roots"] = [0, 1]
        stats = dict(hosts=[self.window(samples)])
        check_drain(stats, [samples], 0, 10000000, 0, 10000)
        self.assertEqual(stats["violations"], [])
        self.assertEqual(stats["hosts"][0]["clear_by_us"], 9010100)
        stats = dict(hosts=[self.window(samples)])
        check_drain(stats, [samples], 0, 10000000, 8000000, 10000)
        self.assertEqual(stats["violations"], ["undrained"])
        self.assertNotIn("clear_by_us", stats["hosts"][0])

    def test_missing_verification_and_histogram_counts_rejected(self):
        op = dict(succeeded=1, verified=1, completed=1, errors={}, latency_us={"200": 1})
        row = dict(completed=1, failed=0, operations=dict(GET=op), dispatch_delay_us={"1": 1},
                   missed_busy=0, missed_bandwidth=0, missed_late=0, missed_no_live_key=0)
        stats = dict(completed=1, dispatched=1, action_us=dict(samples=1))
        check_operations(stats, [row], 1)
        self.assertEqual(stats["verified_gets"], 1)
        for change in (dict(verified=0), dict(latency_us={}), dict(errors={"PayloadMismatch": 1})):
            with self.assertRaises(ValueError):
                check_operations(stats, [dict(row, operations=dict(GET=dict(op, **change)))], 1)

    def test_thresholds_sparse_sample_and_growth_on_a_single_host(self):
        row = dict(failed=0, scheduled=200, missed=2, action_us=dict(samples=198, p99=200000),
                   hosts=[dict(growth=2), dict(growth=-5)])
        self.assertEqual(violations(self.recipe, row), [])
        row["hosts"][0]["growth"] = 3
        row.update(missed=3, failed=1, action_us=dict(samples=197, p99=200001))
        self.assertEqual(violations(self.recipe, row), ["errors", "misses", "latency", "reclaim_growth"])
        self.assertIn("sparse", violations(self.recipe, dict(row, action_us=dict(samples=0))))

    def experiment(self, cluster):
        identity = dict(hosts=["host"], endpoints=["host"], storage={}, client_sha256="client",
                        tolerance_us=10000, plan=dict(cluster_id=cluster, members=[1], dataset={}))
        row = dict(violations=[], missed=0, failed=0, action_us=dict(p99=1000), completed=100)
        results = {name: dict(phases={p["name"]: deepcopy(row) for p in spec["phases"]})
                   for name, spec in trials(self.recipe)}
        return dict(recipe=deepcopy(self.recipe), identity=identity, trials=results)

    def test_no_interpolation_and_no_averaging_away_a_bad_repeat(self):
        a, b = self.experiment("a"), self.experiment("b")
        second = b["trials"]["mixed-step-2"]["phases"]
        second["rate-60"]["violations"] = ["latency"]
        second["rate-60"]["action_us"]["p99"] = 300000
        second["drain"]["violations"] = ["undrained"]
        b["trials"]["mixed-soak"]["phases"]["drain"]["violations"] = ["undrained"]
        row = compare(a, b)["comparisons"][0]
        self.assertEqual(row["lost_steps"], [60, 120])
        self.assertEqual(row["candidate"]["steps"]["rate-60"]["p99_us"], [1000, 300000])
        self.assertFalse(row["candidate"]["recovered_and_drained"])
        self.assertFalse(row["candidate"]["soak_confirmed"])
        del b["trials"]["mixed-step-1"]
        with self.assertRaises(KeyError):
            profile_result(self.recipe, b["trials"], "mixed")

    def test_trace_windows_exclude_gaps_and_do_not_export_details(self):
        def event(ts, text):
            return f"trace ts_us={ts} trace_id=user depth=1 event={text}\n".encode()

        windows = [dict(begin=10, end=30), dict(begin=40, end=60)]
        wait = "metadata_command_session_wait target=storage wait_us=315"
        rows = [event(t, wait) for t in (1, 10, 21, 30, 39)]
        rows.extend([event(40, "object_payload_reclaim_event target=storage event=pg_capacity_deferred"),
                     event(48, "request_finish path=secret"),
                     event(50, "storage_rpc_error target=storage error_code=MetadataCommandContention extra=x"),
                     event(60, wait)])
        a, b = trace_counts(rows, windows)
        self.assertEqual(dict(a), dict(metadata_command_session_wait=2,
                                      max_session_wait_us=315, session_wait_us=630))
        self.assertEqual(dict(b), dict(object_payload_reclaim_event=1, pg_capacity_deferred=1,
                                      storage_rpc_error=1, metadata_contention=1))
        partial = trace_counts(rows[:-1], windows)
        self.assertEqual(partial, [a, None])
        self.assertEqual(trace_counts([], windows), [None, None])

    def test_pg_lock_traces_group_waiters_and_initial_holders_separately(self):
        def event(ts, outcome, kind, ahead, holder, wait, sleeps=0):
            return (f"trace ts_us={ts} trace_id=secret depth=0 event=metadata_command_session_{outcome} "
                    f"target=storage node_id=7 pg_id=3 wait_us={wait} rpc_kind={kind} ahead={ahead} "
                    f"initial_holder_kind={holder or 0} held={int(holder is not None)} "
                    f"sleeps={sleeps}\n").encode()

        lines = [event(1, "wait", 121, 1, 22, 300),
                 event(10, "wait", 22, 1, 121, 8),
                 event(11, "wait", 22, 3, 121, 7, 4),
                 event(12, "wait", 121, 1, 0, 3),
                 event(13, "timeout", 22, 2, 121, 500000),
                 event(14, "timeout", 121, 0, None, 0),
                 event(20, "wait", 121, 1, 22, 300)]
        row, = trace_counts(lines, [dict(begin=10, end=20)])
        self.assertEqual(row["metadata_command_session_wait"], 3)
        self.assertEqual(row["session_wait_us"], 18)
        self.assertEqual(row["metadata_command_session_timeout"], 2)
        wait = row["pg_lock"]["wait"]
        self.assertEqual(wait["by_rpc"]["22"], dict(count=2, wait_us=15, max_wait_us=8, max_ahead=3,
                                                    sleeps=4))
        self.assertEqual(wait["by_initial_holder"]["121"], wait["by_rpc"]["22"])
        self.assertEqual(wait["by_initial_holder"]["0"]["wait_us"], 3)
        timeout = row["pg_lock"]["timeout"]["by_rpc"]
        self.assertEqual(timeout["22"]["wait_us"], 500000)
        self.assertEqual(timeout["121"]["max_ahead"], 0)
        self.assertEqual(row["pg_lock"]["timeout"]["by_initial_holder"]["none"]["count"], 1)
        self.assertNotIn("secret", json.dumps(row))
        legacy = b"trace ts_us=15 trace_id=x depth=0 event=metadata_command_session_wait target=storage wait_us=3\n"
        self.assertEqual(trace_counts([*lines[:-1], legacy, lines[-1]], [dict(begin=10, end=20)]), [None])

    def test_invalid_pg_lock_fields_invalidate_only_the_affected_window(self):
        suffix = " held=1 sleeps=0"
        for detail in ("rpc_kind=secret", "rpc_kind=22 ahead=1",
                       "rpc_kind=65536 ahead=2 initial_holder_kind=0" + suffix,
                       "rpc_kind=22 ahead=0 initial_holder_kind=121" + suffix,
                       "rpc_kind=22 ahead=0 initial_holder_kind=0 held=0 sleeps=1",
                       "rpc_kind=22 ahead=1 initial_holder_kind=121 held=0 sleeps=0"):
            with self.subTest(detail=detail):
                lines = [b"trace ts_us=1 trace_id=x depth=0 event=start target=storage\n",
                         (f"trace ts_us=11 trace_id=x depth=0 event=metadata_command_session_wait "
                          f"target=storage wait_us=4 {detail}\n").encode(),
                         b"trace ts_us=30 trace_id=x depth=0 event=end target=storage\n"]
                windows = [dict(begin=10, end=20), dict(begin=20, end=30)]
                self.assertEqual(trace_counts(lines, windows), [None, {}])

    def test_unmatched_build_inputs(self):
        a = self.experiment("a")
        for key in ("hosts", "client_sha256", "storage", "endpoints", "tolerance_us"):
            b = self.experiment("b")
            b["identity"][key] = None
            with self.assertRaises(ValueError):
                compare(a, b)
        b = self.experiment("b")
        b["identity"]["plan"]["members"] = [2]
        with self.assertRaises(ValueError):
            compare(a, b)
        with self.assertRaises(ValueError):
            compare(a, a)


if __name__ == "__main__":
    unittest.main()
