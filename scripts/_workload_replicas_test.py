# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import asyncio
from copy import deepcopy
import json
from pathlib import Path
import runpy
import tempfile
from types import SimpleNamespace
import unittest

from _workload_distributed import assign, partition
from _workload_publications import PUT, log_hash
from _workload_replicas import replay, verify


class ReplicaTests(unittest.TestCase):
    def setUp(self):
        endpoints = ["http://one", "http://two", "http://three"]
        data = dict(bucket="test", objects=3, object_bytes=1024, seed=42)
        plan = dict(cluster_id="test", dataset=data, members=assign(data, endpoints[:1]))
        schedule = dict(concurrency=1, sample_ms=100, max_seconds=1, mutation_run="a"*32,
                        phases=[dict(name="write", duration_ms=100, arrivals=1, workload="put-get")])
        roles = dict(storage="1:1", frontend="2:2", control="3:3")
        hosts = [dict(machine=str(n)*64) for n in range(1, 4)]
        self.launch = dict(plan=plan, cluster_id="test", endpoints=endpoints, hosts=hosts,
                           roles_before=[{k: dict(identity=v) for k, v in roles.items()} for _ in hosts],
                           cluster_sha256="b"*64, schedule=schedule, start_unix_us=1, tolerance_us=100,
                           storage=dict(pg_count=1, ec_data_shards=1, ec_parity_shards=1),
                           publication_audit=dict(version=1, decoder_sha256="c"*64, tail_seconds=1))
        member = plan["members"][0]
        action = dict(scheduled=1, completed=1, dispatched=1, failed=0)
        counts = dict(completed=1, succeeded=1, errors={})
        self.phase = dict(**action, name="write", offset_ms=0, missed_late=0, missed_busy=0,
                          missed_bandwidth=0, missed_no_live_key=0,
                          operations=dict(PUT=counts, GET=dict(counts, verified=1)))
        self.mutation = dict(sequence=0, attempt=1, id="a"*32+"-0", index=0, op="PUT",
                             request_id="A"*16, error=None)
        timeline = dict(interval_ms=100, start_unix_us=1, end_unix_us=100001, start_uncertainty_us=0,
                        end_uncertainty_us=0, bins=[dict(action, missed=0)])
        self.reports = {"client-0": dict(manifest=member, config=partition(schedule, plan, 0, 1),
                                         mutations=[self.mutation], phases=[self.phase],
                                         timeline=timeline, elapsed_us=100000)}
        initial = dict(epoch=3, index=0, hash=0, pending=0)
        last = dict(epoch=3, index=1, hash=log_hash(3, 0, 1, 0, 5), pending=0)
        route = dict(pg=0, epoch=3, primary=1, actors=[1, 3])
        base = dict(format_version=2, roles=roles, runs={"client-0": "a"*32},
                    routing=dict(epoch=3, routes=[route]))
        command = dict(epoch=3, pg=0, index=1, previous=0, hash=last["hash"], checksum=5, kind=PUT,
                       bucket="test", key=member["namespace"]+"/objects/00000000",
                       marker=self.mutation["id"], request_id=self.mutation["request_id"])
        self.evidence = []
        for n, host in enumerate(hosts, 1):
            opening = dict(base, boundary="start", heads=[initial], before_ns=1, after_ns=2)
            closing = dict(base, boundary="end", heads=[last], exited_ns=3, before_ns=1000000003,
                           after_ns=1000000004, watermark_count=1)
            rows = [opening, command, dict(last, watermark=0, ordinal=1), closing]
            if n == 2:
                rows = [opening, dict(closing, heads=[initial], watermark_count=0)]
            self.evidence.append(dict(number=n, **host, cluster_sha256="b"*64, decoder_sha256="c"*64,
                                      rows=[deepcopy(row) for row in rows], errors=[]))

        self.launch["publication_audit"]["openings"] = [deepcopy(r["rows"][0]) for r in self.evidence]

    def check(self):
        return verify(self.launch, self.reports, self.evidence)

    def test_single_generator_two_actors_and_one_non_actor(self):
        rows = self.evidence[0]["rows"]
        rows.insert(1, dict(rows[1]))
        self.assertEqual(self.check(), dict(commands=1, copies=2, puts=1, deletes=0,
                                            gaps=0, watermarks=[1, 0, 1], tail_seconds=1, issues=[]))

    def test_wrong_host_and_missing_host(self):
        self.evidence[2] = self.evidence[0]
        with self.assertRaisesRegex(ValueError, "identity"):
            self.check()
        self.evidence.pop()
        with self.assertRaisesRegex(ValueError, "deployment"):
            self.check()

    def test_same_copy_count_on_wrong_actors(self):
        self.evidence[1]["rows"], self.evidence[2]["rows"] = self.evidence[2]["rows"], self.evidence[1]["rows"]
        self.assertEqual(self.check()["issues"], ["replica_watermark_mismatch", "wrong_command_replicas"])

    def test_changed_projection_at_same_position(self):
        self.evidence[2]["rows"][1]["request_id"] = "B"*16
        result = self.check()
        self.assertEqual(result["puts"], 1)
        self.assertEqual(result["issues"], ["conflicting_command", "uncorrelated_publication"])

    def test_local_chain_and_tail_checks_on_each_actor(self):
        rows = self.evidence[2]["rows"]
        del rows[1]["checksum"]
        del rows[2]
        rows[-1]["before_ns"] -= 1
        issues = self.check()["issues"]
        for finding in ("invalid_command_hash", "incomplete_watermarks", "incomplete_end_watermark"):
            self.assertIn(finding, issues)

    def test_changed_route_or_process_even_on_non_actor(self):
        end = self.evidence[1]["rows"][-1]
        end["routing"]["epoch"] += 1
        end["roles"]["storage"] = "1:5"
        self.assertEqual(self.check()["issues"], ["cluster_process_changed", "routing_changed"])

    def test_preflight_requires_matching_acting_heads(self):
        self.launch["publication_audit"]["openings"][2]["heads"][0]["index"] = 1
        with self.assertRaisesRegex(ValueError, "disagree at preflight"):
            self.check()

    def test_reader_failure_without_closing_boundary(self):
        self.evidence[0]["errors"].append("reader stopped")
        self.evidence[0]["rows"].pop()
        issues = self.check()["issues"]
        self.assertIn("replica_collection_error", issues)
        self.assertIn("missing_replica_boundary", issues)

    def test_wrong_run(self):
        self.evidence[2]["rows"][0]["runs"]["client-0"] = "f"*32
        with self.assertRaisesRegex(ValueError, "initial"):
            self.check()

    def reject_put(self):
        self.mutation["error"] = "SlowDown"
        self.phase.update(failed=1, operations=dict(PUT=dict(completed=1, succeeded=0, errors=dict(SlowDown=1))))
        self.reports["client-0"]["timeline"]["bins"][0]["failed"] = 1

    def test_rejected_publication_survives_loss_of_other_copy(self):
        self.reject_put()
        self.evidence[0] = None
        issues = self.check()["issues"]
        self.assertIn("missing_replica", issues)
        self.assertIn("rejected_put_published", issues)
        self.assertIn("wrong_command_replicas", issues)

    def test_conflicting_abandonment_does_not_hide_rejection_in_either_order(self):
        self.reject_put()
        left, right = self.evidence[0]["rows"], self.evidence[2]["rows"]
        left[1]["kind"] = "Abandoned"
        for key in ("marker", "request_id", "key", "bucket"):
            del left[1][key]
        first = self.check()
        left[1], right[1] = right[1], left[1]
        self.assertEqual(first, self.check())
        self.assertEqual(first["puts"], 1)
        self.assertEqual(first["commands"], 1)
        self.assertEqual(first["issues"], ["conflicting_command", "rejected_put_published"])

    def test_partial_attempt_preserves_independent_evidence(self):
        self.reject_put()
        for field in ("request_id", "id", "index", "op", "sequence", "attempt", "error"):
            with self.subTest(field=field):
                saved = self.mutation.pop(field)
                issues = self.check()["issues"]
                self.mutation[field] = saved
                self.assertIn("invalid_client_evidence", issues)
                if field == "error":
                    self.assertNotIn("rejected_put_published", issues)
                    self.assertNotIn("failed_put_published", issues)
                else:
                    self.assertIn("rejected_put_published", issues)

    def test_durable_marker_identifies_rejection_without_op_or_request_id(self):
        self.reject_put()
        del self.mutation["op"], self.mutation["request_id"]
        issues = self.check()["issues"]
        self.assertIn("invalid_client_evidence", issues)
        self.assertIn("rejected_put_published", issues)
        self.assertNotIn("unknown_put", issues)

        # Without a matching durable marker, the operation remains unknown.
        self.mutation["id"] = "b"*32 + "-0"
        issues = self.check()["issues"]
        self.assertIn("unknown_put", issues)
        self.assertNotIn("rejected_put_published", issues)

    def test_malformed_neighbor_does_not_hide_rejected_put(self):
        self.reject_put()
        self.reports["client-0"]["mutations"].insert(0, {})
        issues = self.check()["issues"]
        self.assertIn("invalid_client_evidence", issues)
        self.assertIn("rejected_put_published", issues)

    def test_late_report_survives_history_read_failure(self):
        collect = runpy.run_path(str(Path(__file__).with_name("multihost-workload")))["collect_reports"]
        self.reject_put()
        report = self.reports["client-0"]
        evidence = self.evidence

        class Agent:
            def __init__(self, index):
                self.index = index

            async def call(self, command, **kwargs):
                if command == "run":
                    raise TimeoutError("client deadline")
                if self.index == 0:
                    return dict(status=1, report=report)
                return evidence[self.index]

            async def receive(self):
                if lose_history:
                    raise ConnectionError("lost history")
                return evidence[self.index]

        for lose_history in (False, True):
            with self.subTest(lose_history=lose_history), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp)
                (output / "launch.json").write_text(json.dumps(self.launch))
                args = SimpleNamespace(output=output, audit_publications=1)
                state = dict(issues=[])
                agents = [Agent(i) for i in range(3)]
                with self.assertRaisesRegex(ValueError, "client deadline"):
                    asyncio.run(collect(args, state, agents, [report["manifest"]], [report["config"]], 1))
                client = json.loads((output / "client-0.json").read_text())
                self.assertEqual(client, dict(status=1, report=report, late=True))
                self.assertEqual(state["publications"], replay(output))
                issues = state["publications"]["issues"]
                self.assertIn("late_client_report", issues)
                self.assertIn("rejected_put_published", issues)
                self.assertNotIn("missing_client_report", issues)
                self.assertEqual("missing_replica" in issues, lose_history)

    def test_collect_after_missing_client_or_disconnect(self):
        collect = runpy.run_path(str(Path(__file__).with_name("multihost-workload")))["collect_reports"]
        self.reject_put()
        plan, schedule = self.launch["plan"], self.launch["schedule"]
        members = plan["members"] = assign(plan["dataset"], self.launch["endpoints"][:2])
        schedule["concurrency"] = schedule["phases"][0]["arrivals"] = 2
        configs = [partition(schedule, plan, i, 1) for i in range(2)]
        report = dict(self.reports["client-0"], manifest=members[0], config=configs[0])
        for replica in self.evidence:
            rows = replica["rows"]
            for boundary in (rows[0], rows[-1]):
                boundary["runs"]["client-1"] = schedule["mutation_run"]
            if len(rows) > 2:
                rows[1]["key"] = members[0]["namespace"] + "/objects/00000000"
        self.launch["publication_audit"]["openings"] = [r["rows"][0] for r in self.evidence]

        class Agent:
            def __init__(self, index):
                self.index = index

            async def call(self, command, **kwargs):
                if command == "finish_history":
                    finished.append(self.index)
                if self.index == 1 and disconnected:
                    raise ConnectionError("disconnected")
                if command == "run":
                    return dict(status=1, report=report if self.index == 0 else None)
                return evidence[self.index]

        evidence = self.evidence
        for disconnected in (False, True):
            with self.subTest(disconnected=disconnected), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp)
                (output / "launch.json").write_text(json.dumps(self.launch))
                args = SimpleNamespace(output=output, audit_publications=1)
                state = dict(issues=[])
                finished = []
                agents = [Agent(i) for i in range(3)]
                with self.assertRaisesRegex(ValueError, "disconnected" if disconnected else "missing client report"):
                    asyncio.run(collect(args, state, agents, members, configs, 1))
                self.assertCountEqual(finished, [0, 1, 2])
                self.assertEqual(len(list(output.glob("replica-*.json"))), 2 if disconnected else 3)
                self.assertEqual(state["publications"], replay(output))
                expected = {"missing_client_report", "rejected_put_published"}
                if disconnected:
                    expected.add("missing_replica")
                self.assertEqual(set(state["publications"]["issues"]), expected)
