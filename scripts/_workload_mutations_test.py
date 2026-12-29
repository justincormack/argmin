# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import json
from pathlib import Path
import tempfile
import unittest

from _workload_mutations import check_request_ids, recording_schedule, save_launch, validate_mutations


class MutationTests(unittest.TestCase):
    def setUp(self):
        self.manifest = dict(dataset=dict(objects=2, seed=42))
        self.config = recording_schedule(dict(
            concurrency=1, max_seconds=2, partition=dict(index=1, clients=2, mix_seed=33),
            phases=[dict(name="start", arrivals=3, workload="put-get"),
                    dict(name="idle", arrivals=0, workload="put-get"),
                    dict(name="end", arrivals=4, workload={"mix": "mixed"})]))
        run = self.config["mutation_run"]
        self.report = dict(
            config=self.config, manifest=self.manifest, elapsed_us=1_000_000,
            phases=[dict(name="start", dispatched=1, completed=1, failed=0, operations=dict(
                        PUT=dict(completed=1, succeeded=1, errors={}),
                        GET=dict(completed=1, succeeded=1, errors={}, verified=1))),
                    dict(name="idle", dispatched=0, completed=0, failed=0, operations={}),
                    dict(name="end", dispatched=1, completed=1, failed=1, operations=dict(
                        DELETE=dict(completed=1, succeeded=0, errors=dict(SlowDown=1))))],
            mutations=[dict(sequence=1, index=0, op="PUT", id=f"{run}-1",
                            attempt=1, request_id="one", error=None),
                       dict(sequence=3, index=1, op="DELETE", id=f"{run}-3",
                            attempt=1, request_id="two", error="SlowDown")])

    def check(self):
        validate_mutations(self.report, self.manifest, self.config)

    def test_saved_run_and_fresh_restart(self):
        self.check()
        with tempfile.TemporaryDirectory() as tmp:
            save_launch(Path(tmp), self.config)
            saved = json.loads((Path(tmp) / "launch.json").read_text())
            validate_mutations(self.report, self.manifest, saved)
            with self.assertRaises(FileExistsError):
                save_launch(Path(tmp), self.config)
            with self.assertRaises(ValueError):
                recording_schedule(saved)
            del saved["mutation_run"]
            with self.assertRaises(ValueError):
                validate_mutations(self.report, self.manifest, recording_schedule(saved))

    def test_attempt_identity_and_outcome(self):
        run = self.config["mutation_run"]
        row = self.report["mutations"][1]
        for change in (dict(sequence=4, id=f"{run}-4"), dict(sequence=1, id=f"{run}-1"),
                       dict(sequence=7, id=f"{run}-7"), dict(id=f"{run}-5"),
                       dict(request_id=None), dict(request_id="one"), dict(attempt=2),
                       dict(index=2), dict(error=None), dict(op="PUT")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.report["mutations"][1] = dict(row, **change)
                self.check()

    def test_missing_records_or_totals(self):
        self.report["mutations"].pop(0)
        with self.assertRaises(ValueError):
            self.check()
        self.report["phases"][0]["operations"].clear()
        with self.assertRaises(ValueError):
            self.check()

    def test_missing_mixed_write_and_counter(self):
        self.report["mutations"].pop()
        self.report["phases"][2]["operations"].clear()
        with self.assertRaises(ValueError):
            self.check()

    def test_cross_client_request_collision(self):
        with self.assertRaises(ValueError):
            check_request_ids([self.report, self.report])

    def test_disabled(self):
        validate_mutations({}, {}, {})
        with self.assertRaises(ValueError):
            validate_mutations(self.report, {}, {})

    def test_partition_uses_global_mix_seed_and_sequence(self):
        # Seed 33 selects DELETE at 3 and PUT at 5. Local seed 42 selects GET at 3.
        self.check()
        self.report["mutations"][1].update(sequence=5, id=self.config["mutation_run"] + "-5")
        with self.assertRaisesRegex(ValueError, "seeded arrival"):
            self.check()

    def test_delete_on_read_and_empty_worker_refill(self):
        del self.config["partition"]
        self.config["phases"] = [dict(name="mixed", arrivals=11, workload={"mix": "mixed"})]
        run = self.config["mutation_run"]
        delete, put = self.report["mutations"]
        delete.update(sequence=8, id=run+"-8", index=0, op="DELETE")
        put.update(sequence=10, id=run+"-10", index=0, op="PUT", error=None)
        self.report["phases"] = [dict(name="mixed", dispatched=2, completed=2, failed=0,
                                      operations={op: dict(completed=1, succeeded=1, errors={})
                                                  for op in ("PUT", "DELETE")})]
        # Seed 42 selects GET at 0 and 10. With one slot per worker, the
        # successful DELETE at 8 forces a refill for worker zero at 10.
        self.config["concurrency"] = 2
        self.check()
        delete.update(sequence=0, id=run+"-0")
        with self.assertRaisesRegex(ValueError, "seeded arrival"):
            self.check()
        delete.update(sequence=8, id=run+"-8")
        self.config["concurrency"] = 1
        with self.assertRaisesRegex(ValueError, "seeded arrival"):
            self.check()

    def test_verified_follow_up_required(self):
        phase = self.report["phases"][0]
        ops = phase["operations"]
        for workload in ("put-get", "head-get"):
            if workload == "head-get":
                self.config["phases"][0]["workload"] = workload
                ops["HEAD"] = ops.pop("PUT")
                self.report["mutations"].pop(0)
            self.check()
            get = ops.pop("GET")
            with self.assertRaisesRegex(ValueError, "verified GET"):
                self.check()
            ops["GET"] = dict(get, verified=0)
            with self.assertRaisesRegex(ValueError, "verified GET"):
                self.check()
            ops["GET"] = get

    def test_deadline_can_skip_only_one_follow_up_per_worker(self):
        self.config["phases"] = [dict(name="end", arrivals=4, workload="head-get")]
        self.report.update(elapsed_us=2_000_000, mutations=[], phases=[
            dict(name="end", dispatched=2, completed=2, failed=2,
                 operations=dict(HEAD=dict(completed=2, succeeded=2, errors={})))])
        self.config["concurrency"] = 2
        self.report["deadline_dispatches"] = [
            dict(sequence=3, worker=0, skipped_get=True),
            dict(sequence=1, worker=0, skipped_get=True)]
        with self.assertRaisesRegex(ValueError, "deadline"):
            self.check()
        self.report["deadline_dispatches"][0]["worker"] = 1
        self.check()

    def test_workflow_failure_accounting(self):
        phase = self.report["phases"][0]
        phase["failed"] = 1
        ops = phase["operations"]
        ops["GET"] = dict(completed=1, succeeded=0, errors=dict(MutationMismatch=1), verified=0)
        self.check()
        del ops["GET"]
        with self.assertRaisesRegex(ValueError, "verified GET"):
            self.check()
        self.report["elapsed_us"] = 2_000_000
        with self.assertRaisesRegex(ValueError, "deadline dispatch evidence"):
            self.check()
        self.report["deadline_dispatches"] = [
            dict(sequence=3, worker=0, skipped_get=False),
            dict(sequence=1, worker=0, skipped_get=True)]
        with self.assertRaisesRegex(ValueError, "dispatched after"):
            self.check()
        self.config["concurrency"] = 2
        with self.assertRaisesRegex(ValueError, "mutation worker"):
            self.check()
        self.report["deadline_dispatches"][0]["worker"] = 1
        self.check()
        phase["failed"] = 0
        with self.assertRaisesRegex(ValueError, "verified GET"):
            self.check()
        phase["failed"] = 1
        del self.report["deadline_dispatches"]
        self.report["elapsed_us"] = 1_000_000
        ops["PUT"] = dict(completed=1, succeeded=0, errors=dict(SlowDown=1))
        self.report["mutations"][0]["error"] = "SlowDown"
        self.check()
        ops["GET"] = dict(completed=1, succeeded=0, errors=dict(Timeout=1), verified=0)
        with self.assertRaisesRegex(ValueError, "verified GET"):
            self.check()

    def test_read_after_skipped_follow_up(self):
        self.config["phases"] = [dict(name="end", arrivals=4, workload="head-get")]
        self.report.update(elapsed_us=2_000_000, mutations=[], phases=[
            dict(name="end", dispatched=2, completed=2, failed=1,
                 operations=dict(HEAD=dict(completed=2, succeeded=2, errors={}),
                                 GET=dict(completed=1, succeeded=1, verified=1, errors={})))])
        trace = self.report["deadline_dispatches"] = [
            dict(sequence=1, worker=0, skipped_get=True),
            dict(sequence=3, worker=0, skipped_get=False)]
        with self.assertRaisesRegex(ValueError, "dispatched after"):
            self.check()
        trace[0]["skipped_get"], trace[1]["skipped_get"] = False, True
        self.check()
        trace.pop(0)
        with self.assertRaisesRegex(ValueError, "phase outcomes"):
            self.check()
