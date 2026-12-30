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
from unittest.mock import patch

import _workload_deadline as clock
import _workload_remote as remote
from _workload_distributed import assign, partition
from _workload_publications import PUT, log_hash
from _workload_recovery import GAUGES, ROOTS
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

    def add_recovery(self):
        def probe(row, start):
            pg = dict(row["heads"][0], pg=0, version=3, version_after=3)
            pg.update(dict.fromkeys(ROOTS, 0))
            return dict(before_ns=start, after_ns=start+1, pgs=[pg], runtime=dict.fromkeys(GAUGES, 0))

        # Local monotonic timestamps are intentionally unrelated.
        origins = [7000, 50, 900]
        tails = [t + 1_000_000_000 for t in origins]
        for i, replica in enumerate(self.evidence):
            opening, closing = replica["rows"][0], replica["rows"][-1]
            endpoint = self.launch["endpoints"][i]
            origin, tail = origins[i], tails[i]
            opening.update(format_version=4, endpoint=endpoint, before_ns=origin-2, after_ns=origin-1,
                           recovery_timeout=1, recovery=probe(opening, origin-4))
            wait = dict(start_ns=tail, attempts=1, first_busy=None, last=probe(closing, tail+2),
                        confirmation=probe(closing, tail+15))
            window = dict(before_ns=tail+4, after_ns=tail+12, waits=[t+3 for t in tails],
                          reads=[t+12 for t in tails])
            closing.update(format_version=4, endpoint=endpoint, exited_ns=origin, before_ns=tail+18,
                           after_ns=tail+19, recovery=wait, read_window=window, rejection_reads={})
        self.launch["publication_audit"].update(
            version=2, recovery_timeout=1, openings=[deepcopy(r["rows"][0]) for r in self.evidence])

    def test_failed_final_scan_preserves_completed_get_and_probes(self):
        self.reject_put()
        self.add_recovery()
        replica = self.evidence[0]
        opening, closing = replica["rows"][0], replica["rows"][-1]
        window = closing["read_window"]
        read = dict(index=0, request_id="R"*16, state="failed", error="PayloadMismatch")
        batch = dict(run=self.launch["schedule"]["mutation_run"], reads=[read],
                     manifest=self.launch["plan"]["members"][0])
        recovery = SimpleNamespace(endpoint=opening["endpoint"], opening=opening["recovery"],
                                   seconds=1, wait=closing["recovery"], window=window, reads={})
        msg = dict(number=1, pg_count=1, runs=opening["runs"], tail_seconds=1)

        def scan(boundary=None):
            if boundary == "end":
                raise ValueError("missing applied publication row in PG 0 at 1")
            return opening["heads"]

        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(remote, "Replica"), patch.object(remote, "time") as clock,
              patch.object(remote, "roles", return_value=self.launch["roles_before"][0]),
              patch.object(remote, "routes", return_value=opening["routing"]),
              patch("_workload_log.LogReader") as reader):
            reader.return_value.watermark_count = 0
            reader.return_value.scan.side_effect = scan
            clock.monotonic_ns.side_effect = [opening["before_ns"], opening["after_ns"], closing["exited_ns"],
                                               closing["before_ns"]-1, closing["before_ns"]]
            start, tail, finish = remote.start_history(Path(tmp), msg, recovery)
            self.launch["publication_audit"]["openings"][0] = start
            tail()
            recovery.reads = dict(before_ns=window["before_ns"]+1, after_ns=window["after_ns"]-1, result=batch)
            replica.update(json.loads(json.dumps(finish())))

        self.assertEqual(replica["errors"], ["missing applied publication row in PG 0 at 1"])
        self.assertEqual(replica["rows"], [start])
        self.assertEqual(replica["observations"]["recovery"], recovery.wait)
        result = self.check()
        self.assertEqual(result["recovery"][0]["status"], "unconfirmed")
        for issue in ("missing_replica_boundary", "replica_collection_error", "rejected_payload_mismatch"):
            self.assertIn(issue, result["issues"])
        self.assertNotIn("incomplete_recovery_barrier", result["issues"])

    def test_independent_observations_require_matching_run_and_time_bounds(self):
        self.add_recovery()
        replica = self.evidence[0]
        closing = replica["rows"][-1]
        observations = dict(runs=closing["runs"], endpoint=closing["endpoint"],
                            exited_ns=closing["exited_ns"], recorded_ns=closing["before_ns"]-1)
        for field in ("recovery", "read_window", "rejection_reads"):
            observations[field] = closing.pop(field)
        replica["observations"] = observations
        self.assertEqual(self.check()["issues"], [])
        for change in (dict(runs={}), dict(recorded_ns=closing["before_ns"]+1), dict(exited_ns=0)):
            replica["observations"] = dict(observations, **change)
            self.assertIn("invalid_recovery_observations", self.check()["issues"])
        del replica["observations"]
        self.assertIn("missing_recovery_observations", self.check()["issues"])

    def test_close_waits_for_each_phase_and_drains_late_acknowledgements(self):
        close = runpy.run_path(str(Path(__file__).with_name("multihost-workload")))["close_histories"]
        events = []
        evidence = self.evidence

        class Agent:
            def __init__(self, i):
                self.i = i

            async def call(self, command, **kwargs):
                await asyncio.sleep(0)
                events.append((command, kwargs))
                if command == "recover":
                    if self.i == 1:
                        raise TimeoutError
                    return dict(phase=command, after_ns=100+self.i)
                if command == "verify_reads":
                    if self.i == 1:
                        return dict(phase="recover", after_ns=101)
                    return dict(phase=command, after_ns=200+self.i)
                return evidence[self.i]

            async def receive(self):
                return dict(phase="verify_reads", after_ns=200+self.i)

        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(output=Path(tmp), audit_publications=1)
            state = dict(issues=[], publication_audit=dict(recovery_timeout=2))
            asyncio.run(close(args, state, [Agent(i) for i in range(3)]))
            self.assertEqual(events, [("recover", {})]*3
                             + [("verify_reads", dict(waits=[100, None, 102]))]*3
                             + [("finish_history", dict(reads=[200, 201, 202]))]*3)
            self.assertIn("TimeoutError", state["issues"][0])
            self.assertEqual(len(list(args.output.glob("replica-*.json"))), 3)

    def test_socket_replay_checks_non_generator_clock_and_preserves_publication_failure(self):
        self.add_recovery()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        directory = Path(tmp.name)

        def save(name, value):
            (directory / (name + ".json")).write_text(json.dumps(value))

        self.launch["tolerance_us"] = 1000
        run = self.launch["schedule"]["mutation_run"]
        boot = "00000000-0000-0000-0000-000000000001"
        anchors = [dict(machine=h["machine"], boot=boot, send_ns=0, receipt_ns=0, remote_ns=10000)
                   for h in self.launch["hosts"]]
        audit = self.launch["publication_audit"]
        audit.update(version=3, policy=clock.POLICY, before=anchors, socket_root="/obs")
        event = dict(phase="exit", client="client-0", run=run, status=0,
                     machine=anchors[0]["machine"], exited_ns=1_100_020_000)
        exit_record = dict(event, receipt_ns=1_100_011_000)
        save("exit-0", exit_record)
        save("client-0", dict(status=0, report=self.reports["client-0"], receipt_ns=1_100_012_000))
        _, windows = clock.derive(self.launch, [exit_record])
        for i, replica in enumerate(self.evidence):
            opening, closing = replica["rows"][0], replica["rows"][-1]
            host = self.launch["hosts"][i]
            host["host"] = f"grey{i+1}"
            source = dict(host=host["host"], server="2:2", path=f"/obs/fe-{i+1}.sock",
                          schema="/v1/metrics", uid=1000, boot_id=boot, device=1, inode=2, capture="a"*32)

            def probe(original, at):
                return dict(original, before_ns=at, after_ns=at+4, source=source,
                            scrape=dict(source=source, status="ok", before_ns=at+1, after_ns=at+3))

            opening.update(format_version=6, before_ns=8, after_ns=9, recovery=probe(opening["recovery"], 1))
            audit["openings"][i] = deepcopy(opening)
            t = windows[i]["tail_ns"]
            wait = closing.pop("recovery")
            last = probe(wait["last"], t+1)
            (directory / f"recovery-{i}.jsonl").write_text(json.dumps(dict(ordinal=1, sample=last)))
            closing.pop("exited_ns")
            closing.pop("read_window")
            closing.pop("rejection_reads")
            closing.update(format_version=6, window=windows[i], before_ns=t+25, after_ns=t+26)
            replica["observations"] = dict(
                runs=opening["runs"], endpoint=opening["endpoint"], window=windows[i],
                exit=event if i == 0 else None, received_ns=1_100_030_000, recorded_ns=t+22,
                recovery=dict(start_ns=t, attempts=1, confirmation=probe(wait["confirmation"], t+15)),
                read_window=dict(before_ns=t+8, after_ns=t+12, waits=[t+6]*3, reads=[t+12]*3),
                rejection_reads={})
            after = dict(anchors[i], send_ns=3*clock.NS, receipt_ns=3*clock.NS, remote_ns=3*clock.NS+10000)
            timing = dict(run=run, after=after, send_ns=1_100_015_000, ack_ns=t-9994,
                          completed_ns=t+6, window=windows[i])
            save(f"timing-{i}", timing)
            save(f"replica-{i}", replica)
        save("launch", self.launch)
        self.assertEqual(replay(directory)["issues"], [])
        # This receipt fits the opening exchange alone. The closer
        # closing exchange rules it out even though all echoes match.
        original = clock.read(directory, "timing-0")
        early = dict(original, ack_ns=original["ack_ns"] - 1_500_000)
        self.assertLessEqual(clock.bounds(anchors[0], early["completed_ns"])[0], early["ack_ns"])
        self.assertGreater(clock.event_bounds(anchors[0], early["after"], early["completed_ns"])[0], early["ack_ns"])
        save("timing-0", early)
        result = replay(directory)
        self.assertIn("invalid_recovery_acknowledgement", result["issues"])
        self.assertEqual(result["recovery"][0]["status"], "invalid")
        save("timing-0", original)
        for change in (dict(boot="other"), dict(machine=anchors[0]["machine"]),
                       dict(remote_ns=4*clock.NS), dict(receipt_ns=4*clock.NS)):
            save("timing-2", dict(timing, after=dict(after, **change)))
            self.assertIn("invalid_replica_timing", replay(directory)["issues"])
        save("timing-2", timing)
        self.reject_put()
        save("client-0", dict(status=0, report=self.reports["client-0"], receipt_ns=1_100_012_000))
        (directory / "exit-0.json").unlink()
        result = replay(directory)
        self.assertTrue({"invalid_generator_timing", "rejected_put_published"} <= set(result["issues"]))
        self.assertEqual([r["status"] for r in result["recovery"]], ["invalid"]*3)

    def test_recovery_requires_idle_non_generator_and_stable_confirmation(self):
        self.add_recovery()
        result = self.check()
        self.assertEqual(result["issues"], [])
        self.assertEqual([r["status"] for r in result["recovery"]], ["idle"]*3)
        final = self.evidence[1]["rows"][-1]["recovery"]["confirmation"]
        final["runtime"]["metadata_command_recovery_flights_max"] = 1
        self.assertIn("recovery_unconfirmed", self.check()["issues"])
        final["runtime"]["metadata_command_recovery_flights_max"] = 0
        final["pgs"][0].update(version=4, version_after=4)
        self.assertIn("recovery_unconfirmed", self.check()["issues"])

    def test_recovery_requires_all_acknowledgements_and_bounded_window(self):
        self.add_recovery()
        closing = self.evidence[2]["rows"][-1]
        for key in ("waits", "reads"):
            vector = closing["read_window"][key]
            vector[1] += 1
            self.assertIn("incomplete_recovery_barrier", self.check()["issues"])
            vector[1] -= 1
        closing["read_window"]["before_ns"] -= 2
        self.assertIn("invalid_read_window", self.check()["issues"])

    def test_timeout_preserves_missing_confirmation_evidence(self):
        self.add_recovery()
        closing = self.evidence[1]["rows"][-1]
        wait = closing["recovery"]
        for sample in (wait["last"], wait["confirmation"], closing["read_window"], closing):
            sample["before_ns"] += 10**9
            sample["after_ns"] += 10**9
        for replica in self.evidence:
            for key in ("reads", "waits"):
                replica["rows"][-1]["read_window"][key][1] += 10**9
        self.assertEqual(self.check()["issues"], ["recovery_timeout"])
        del wait["confirmation"]["pgs"]
        self.assertEqual(self.check()["issues"], ["incomplete_recovery_probes", "recovery_timeout"])

    def test_recovery_rejects_downgrade_and_endpoint_substitution(self):
        self.add_recovery()
        self.evidence[1]["rows"][-1]["endpoint"] = self.launch["endpoints"][0]
        self.assertIn("recovery_endpoint_changed", self.check()["issues"])
        self.launch["publication_audit"]["version"] = 1
        with self.assertRaisesRegex(ValueError, "unexpected recovery timeout"):
            self.check()

    def test_recovery_requires_reads_and_preserves_competing_findings(self):
        self.reject_put()
        self.add_recovery()
        self.assertIn("incomplete_rejection_reads", self.check()["issues"])
        closing = self.evidence[0]["rows"][-1]
        start = closing["read_window"]["before_ns"]
        read = dict(state="live", marker=None, request_id="R"*16, verified_bytes=1024, index=0)
        batch = dict(run=self.launch["schedule"]["mutation_run"], reads=[read],
                     manifest=self.launch["plan"]["members"][0])
        closing["rejection_reads"] = dict(before_ns=start+1, after_ns=start+3, result=batch)
        result = self.check()
        self.assertEqual(result["recovery"][0]["rejection_reads"], dict(expected=1, verified=1))
        self.assertEqual(result["issues"], ["rejected_put_published"])
        read["marker"] = self.mutation["id"]
        self.evidence[2]["rows"][-1]["recovery"]["confirmation"]["pgs"][0]["streams"] = 1
        self.assertEqual(self.check()["issues"], ["recovery_unconfirmed", "rejected_generation_mismatch",
                                                  "rejected_put_published"])
        closing["rejection_reads"]["before_ns"] = start-1
        self.assertIn("incomplete_rejection_reads", self.check()["issues"])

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
