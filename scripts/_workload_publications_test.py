# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import io
import json
from pathlib import Path
import runpy
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest

from _workload_recovery import GAUGES, ROOTS
from _workload_mutations import STREAM_STEP, stream_word
from _workload_publications import DELETE, PUT, History, log_hash, reconcile, request_issues


class PublicationTests(unittest.TestCase):
    def setUp(self):
        run = "a" * 32
        schedule = dict(mutation_run=run, concurrency=2, max_seconds=2,
                        phases=[dict(name="overwrite", arrivals=3, workload="put-get")])
        manifest = dict(namespace="test", dataset=dict(bucket="b", objects=2, seed=42))
        self.launch = dict(client=dict(manifest=manifest, schedule=schedule))
        self.rows = [dict(id=f"{run}-{seq}", sequence=seq, attempt=1, op="PUT",
                          index=seq % 2, request_id=str(seq), error=None)
                     for seq in range(3)]
        self.phase = dict(name="overwrite", dispatched=3, completed=3, failed=0, operations=dict(
            PUT=dict(completed=3, succeeded=3, errors={}),
            GET=dict(completed=3, succeeded=3, errors={}, verified=3)))
        self.reports = dict(client=dict(manifest=manifest, config=schedule, elapsed_us=1_000_000,
                                        phases=[self.phase], mutations=self.rows))
        self.start = dict(boundary="start", heads=[dict(epoch=1, index=0, hash=0, pending=0)],
                          after_ns=1, runs=dict(client=run))
        self.end = dict(boundary="end", heads=[dict(epoch=1, index=3, hash=0, pending=0)],
                        exited_ns=2, before_ns=1_000_000_002, runs=dict(client=run))
        self.commands = [dict(epoch=1, pg=0, index=i+1, checksum=i+20,
                              kind=PUT, marker=row["id"], key=f'test/objects/{row["index"]:08}', bucket="b")
                         for i, row in enumerate(self.rows)]

        previous = 0
        for row in self.commands:
            row["previous"] = previous
            previous = row["hash"] = log_hash(1, 0, row["index"], previous, row["checksum"])
        self.end["heads"][0]["hash"] = previous

    def append_fourth(self, **changes):
        previous = self.commands[-1]["hash"]
        row = dict(self.commands[0], previous=previous, index=4, **changes)
        row["hash"] = log_hash(1, 0, 4, previous, row["checksum"])
        self.commands.append(row)
        self.end["heads"][0].update(index=4, hash=row["hash"])

    def check(self):
        return reconcile(self.launch, self.reports, [self.start, *self.commands, self.end], 1)

    def test_replay_and_distinct_duplicate(self):
        self.commands.insert(0, dict(self.commands[0]))
        self.assertEqual(self.check()["puts"], 3)
        self.assertEqual(self.check()["issues"], [])
        self.append_fourth()
        self.assertEqual(self.check()["issues"], ["duplicate_put"])

    def test_rejection_after_an_overwrite_and_late_publication(self):
        self.rows[2]["error"] = "SlowDown"
        self.phase.update(failed=1, operations=dict(
            PUT=dict(completed=3, succeeded=2, errors=dict(SlowDown=1)),
            GET=dict(completed=2, succeeded=2, verified=2, errors={})))
        late = self.commands.pop()
        self.end["heads"][0].update(index=2, hash=self.commands[-1]["hash"])
        self.assertEqual(self.check()["issues"], [])
        # Recovery can publish the rejected generation and a later command
        # can replace it before the next GET. Preserve both violations.
        self.commands.append(late)
        self.append_fourth()
        self.assertEqual(self.check()["issues"], ["duplicate_put", "rejected_put_published"])
        del self.commands[1]
        issues = self.check()["issues"]
        self.assertIn("history_gap", issues)
        self.assertIn("rejected_put_published", issues)

    def test_post_tail_read_requires_prior_generation_and_complete_history(self):
        self.launch["client"]["manifest"]["dataset"]["object_bytes"] = 8192
        for i, row in enumerate(self.commands):
            self.rows[i]["request_id"] = row["request_id"] = f"{i:016}"
        self.rows[2]["error"] = "SlowDown"
        self.phase.update(failed=1, operations=dict(
            PUT=dict(completed=3, succeeded=2, errors=dict(SlowDown=1)),
            GET=dict(completed=2, succeeded=2, verified=2, errors={})))
        late = self.commands.pop()
        self.start.update(format_version=3, server_identity="17:42")
        self.end.update(format_version=3, watermark_count=1, before_ns=1_000_000_005,
                        server_identity="17:42", server_changed=False)
        self.end["heads"][0].update(index=2, hash=self.commands[-1]["hash"])
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=2, hash=self.commands[-1]["hash"]))
        self.assertIn("incomplete_rejection_reads", self.check()["issues"])
        live = dict(state="live", marker=self.rows[0]["id"], index=0, request_id="G" * 16,
                    verified_bytes=8192)
        result = dict(run=self.start["runs"]["client"], manifest=self.launch["client"]["manifest"],
                      reads=[live])
        batch = dict(before_ns=1_000_000_002, after_ns=1_000_000_004, result=result)
        self.end["rejection_reads"] = dict(client=batch)
        self.assertEqual(self.check()["issues"], [])
        self.assertEqual(self.check()["rejection_reads"], dict(expected=1, verified=1))
        request = self.rows[2].pop("request_id")
        partial = self.check()
        self.assertIn("invalid_client_evidence", partial["issues"])
        self.assertEqual(partial["rejection_reads"], dict(expected=1, verified=1))
        self.rows[2]["request_id"] = request
        original = self.end
        for change in (dict(server_changed=True), dict(server_identity="17:99"), dict(server_identity=None)):
            self.end = dict(original, **change)
            self.assertIn("server_identity_changed", self.check()["issues"])
        self.end = original
        invalid = [dict(batch, before_ns=1_000_000_001), dict(batch, after_ns=1_000_000_006),
                   dict(batch, result=dict(result, run="b" * 32)), dict(batch, result=dict(result, manifest={}))]
        for reads in ([], [live, live], [dict(live, index=1)], [dict(live, request_id="0" * 16)]):
            invalid.append(dict(batch, result=dict(result, reads=reads)))
        for observation in invalid:
            self.end["rejection_reads"] = dict(client=observation)
            self.assertIn("incomplete_rejection_reads", self.check()["issues"])
        self.end["rejection_reads"] = dict(client=batch)
        for change in (dict(marker=None), dict(marker=self.rows[2]["id"]), dict(verified_bytes=8191)):
            result["reads"] = [dict(live, **change)]
            self.assertIn("rejected_generation_mismatch", self.check()["issues"])
        result["reads"] = [dict(state="failed", index=0, request_id="G" * 16, error="SlowDown")]
        self.commands.extend([late, dict(watermark=0, ordinal=2, epoch=1, index=3, hash=late["hash"])])
        self.end.update(watermark_count=2)
        self.end["heads"][0].update(index=3, hash=late["hash"])
        self.assertEqual(self.check()["issues"], ["rejected_put_published", "rejection_get_failed"])

    def test_recovery_covers_verification_get_and_preserves_late_publication(self):
        self.rows[2]["error"] = "SlowDown"
        self.phase.update(failed=1, operations=dict(
            PUT=dict(completed=3, succeeded=2, errors=dict(SlowDown=1)),
            GET=dict(completed=2, succeeded=2, verified=2, errors={})))
        for i, row in enumerate(self.commands):
            row["request_id"] = self.rows[i]["request_id"] = f"{i:016}"
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=3, hash=self.commands[-1]["hash"]))
        self.launch["client"]["manifest"]["dataset"]["object_bytes"] = 8192
        read = dict(state="live", marker=self.rows[0]["id"], index=0, request_id="G" * 16, verified_bytes=8192)
        result = dict(run=self.start["runs"]["client"], manifest=self.launch["client"]["manifest"],
                      reads=[read])
        tail = 1_000_000_010
        batch = dict(before_ns=tail+5, after_ns=tail+6, result=result)

        def sample(boundary, ts):
            pg = dict(boundary["heads"][0], pg=0, version=2, version_after=2, **dict.fromkeys(ROOTS, 0))
            return dict(pgs=[pg], runtime=dict.fromkeys(GAUGES, 0), before_ns=ts, after_ns=ts+1)

        self.start.update(format_version=4, server_identity="17:42", before_ns=3, after_ns=4,
                          recovery_timeout=1, recovery=sample(self.start, 1))
        wait = dict(start_ns=tail, attempts=1, first_busy=None, last=sample(self.end, tail+1),
                    confirmation=sample(self.end, tail+7))
        self.end.update(format_version=4, server_identity="17:42", server_changed=False, watermark_count=1,
                        exited_ns=10, before_ns=tail+9, recovery=wait, rejection_reads=dict(client=batch))
        self.assertEqual(self.check()["issues"], ["rejected_put_published"])
        batch["before_ns"] = tail
        self.assertIn("incomplete_rejection_reads", self.check()["issues"])
        batch["before_ns"] = tail+5
        wait["confirmation"]["pgs"][0]["streams"] = 1
        self.assertEqual(self.check()["issues"], ["recovery_unconfirmed", "rejected_put_published"])
        del self.end["recovery"]
        self.assertEqual(self.check()["issues"], ["recovery_invalid", "rejected_put_published"])

    def test_socket_audit_preserves_corruption_on_reader_failure_and_checks_window(self):
        self.rows[2]["error"] = "SlowDown"
        self.phase.update(failed=1, operations=dict(
            PUT=dict(completed=3, succeeded=2, errors=dict(SlowDown=1)),
            GET=dict(completed=2, succeeded=2, verified=2, errors={})))
        for i, row in enumerate(self.commands):
            row["request_id"] = self.rows[i]["request_id"] = f"{i:016}"
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=3, hash=self.commands[-1]["hash"]))
        launch = self.launch.pop("client")
        self.launch["foreground"] = launch
        self.reports["foreground"] = self.reports.pop("client")
        launch["manifest"]["dataset"]["object_bytes"] = 8192
        source = dict(schema="/v1/metrics", host="local", boot_id="00000000-0000-0000-0000-000000000001",
                      server="17:42", uid=1000, path="/tmp/x/metrics.sock", device=1, inode=2, capture="a"*32)
        launch.update(metrics_source=source, publication_window=dict(tail_seconds=1, recovery_timeout=1))
        runs = dict(foreground=launch["schedule"]["mutation_run"])

        def sample(boundary, ts):
            pg = dict(boundary["heads"][0], pg=0, version=2, version_after=2, **dict.fromkeys(ROOTS, 0))
            return dict(source=source, before_ns=ts, after_ns=ts+3, pgs=[pg], runtime=dict.fromkeys(GAUGES, 0),
                        scrape=dict(before_ns=ts+1, after_ns=ts+2, source=source, status="ok"))

        tail = 1_000_000_010
        read = dict(state="failed", error="PayloadMismatch", index=0, request_id="G" * 16)
        result = dict(run=runs["foreground"], manifest=launch["manifest"], reads=[read])
        batch = dict(before_ns=tail+5, after_ns=tail+6, result=result)
        self.start.update(format_version=5, server_identity="17:42", before_ns=5, after_ns=6, runs=runs,
                          recovery_timeout=1, recovery=sample(self.start, 1))
        wait = dict(start_ns=tail, attempts=1, previous=[], last=sample(self.end, tail+1),
                    confirmation=sample(self.end, tail+7))
        self.end.update(format_version=5, server_identity="17:42", server_changed=False, watermark_count=1,
                        exited_ns=10, before_ns=tail+11, recovery=wait, rejection_reads=dict(foreground=batch),
                        runs=runs)
        findings = {"rejected_put_published", "rejected_payload_mismatch"}
        self.assertEqual(set(self.check()["issues"]), findings)
        self.start["recovery_timeout"] = 2
        self.assertIn("inconsistent_recovery_budget", self.check()["issues"])
        self.start["recovery_timeout"] = 1
        self.end.update(reader_error="scan_failed", heads=[])
        self.assertTrue(findings | {"history_reader_failed", "incomplete_end_watermark"}
                        <= set(self.check()["issues"]))
        wait["confirmation"]["scrape"]["source"] = dict(source, server="18:99")
        self.assertTrue(findings | {"recovery_invalid"} <= set(self.check()["issues"]))

    def test_missing_request_does_not_hide_publication(self):
        self.rows[2].update(request_id=None, error="Transport")
        self.phase.update(failed=1, operations=dict(
            PUT=dict(completed=3, succeeded=2, errors=dict(Transport=1)),
            GET=dict(completed=2, succeeded=2, verified=2, errors={})))
        issues = self.check()["issues"]
        self.assertIn("failed_put_published", issues)
        self.assertIn("invalid_client_evidence", issues)
        self.assertIn("unresolved_put", issues)

    def test_publication_must_match_key_and_generation(self):
        self.commands[0]["key"] = "test/objects/00000001"
        self.assertEqual(self.check()["issues"], ["wrong_put_key"])
        self.commands[0]["marker"] = None
        self.assertEqual(self.check()["issues"], ["missing_put", "unknown_put"])

    def test_abandonment_and_reclaim_do_not_publish(self):
        for kind in ("Abandoned", "DeleteObjectPayloadReclaim"):
            self.commands[0]["kind"] = kind
            self.assertEqual(self.check()["issues"], ["missing_put"])
        self.commands[0]["kind"] = DELETE
        self.assertIn("delete_count_mismatch", self.check()["issues"])

    def test_storage_v1_log_hash_vector(self):
        self.assertEqual(log_hash(0x0102030405060708, 0x11121314, 0x2122232425262728,
                                  0x3132333435363738, 0x4142434445464748), 0x4fb42acb1485311e)

    def test_complete_checksum_required_even_for_background_commands(self):
        row = self.commands[0]
        row["kind"] = "ReserveObjectGeneration"
        checksum = row.pop("checksum")
        self.assertIn("invalid_command_hash", self.check()["issues"])
        for invalid in (None, True, -1, 2**64, float(checksum), checksum + 1):
            row["checksum"] = invalid
            with self.subTest(invalid=invalid):
                self.assertIn("invalid_command_hash", self.check()["issues"])

    def test_matching_adjacent_hashes_are_insufficient(self):
        self.commands[0]["hash"] ^= 1
        self.commands[1]["previous"] = self.commands[0]["hash"]
        self.assertEqual(self.check()["issues"], ["invalid_command_hash"])

    def test_intermediate_applied_hash_must_match(self):
        mark = dict(watermark=0, epoch=1, index=1, hash=self.commands[0]["hash"])
        self.commands.insert(1, mark)
        self.assertEqual(self.check()["issues"], [])
        mark["hash"] ^= 1
        self.assertEqual(self.check()["issues"], ["invalid_applied_watermark"])

    def test_versioned_watermark_completeness(self):
        self.assertIsNone(self.check()["format_version"])
        self.start["format_version"] = 1
        self.end.update(format_version=1, watermark_count=2)
        first = dict(watermark=0, ordinal=1, epoch=1, index=1, hash=self.commands[0]["hash"])
        last = dict(watermark=0, ordinal=2, epoch=1, index=3, hash=self.commands[2]["hash"])
        commands = self.commands
        self.commands = [commands[0], first, *commands[1:], last]
        self.assertEqual(self.check()["issues"], [])
        self.assertEqual(self.check()["watermarks"], 2)
        for records in (commands, [*commands, last], [commands[0], first, *commands[1:]],
                        [commands[0], first, dict(first), *commands[1:]]):
            self.commands = records
            self.assertIn("incomplete_watermarks", self.check()["issues"])
        self.commands = commands
        self.end["watermark_count"] = 0
        self.assertIn("incomplete_watermarks", self.check()["issues"])

    def test_versioned_idle_window_and_partial_format(self):
        self.rows.clear()
        self.commands.clear()
        self.phase.update(dispatched=0, completed=0, operations={})
        self.end.update(format_version=1, watermark_count=0, heads=self.start["heads"])
        self.assertIn("unexpected_watermark_format", self.check()["issues"])
        self.start["format_version"] = 1
        self.assertEqual(self.check()["issues"], [])
        for field in ("watermark_count", "format_version"):
            value = self.end.pop(field)
            self.assertIn("incomplete_watermarks", self.check()["issues"])
            self.end[field] = value
        self.start["format_version"] = 7
        with self.assertRaisesRegex(ValueError, "unsupported"):
            self.check()

    def test_boundaries_and_hash_chain(self):
        self.commands[1]["previous"] = 999
        self.assertIn("history_gap", self.check()["issues"])
        self.commands[1]["previous"] = self.commands[0]["hash"]
        for change in (dict(pending=1), dict(hash=999), dict(index=4), dict(epoch=2)):
            original = self.end["heads"][0]
            self.end["heads"][0] = dict(original, **change)
            self.assertIn("incomplete_end_watermark", self.check()["issues"])
            self.end["heads"][0] = original
        self.end["before_ns"] -= 1
        self.assertIn("incomplete_end_watermark", self.check()["issues"])
        self.start["runs"]["client"] = "unrelated"
        with self.assertRaises(ValueError):
            self.check()

    def test_delete_evidence_is_key_specific(self):
        # With seed 42, sequence 8 selects DELETE. Slot zero is still live.
        cfg = self.launch["client"]["schedule"]
        cfg["phases"].append(dict(name="delete", arrivals=6, workload={"mix": "mixed"}))
        self.rows.append(dict(sequence=8, index=0, op="DELETE", attempt=1,
                              id=cfg["mutation_run"] + "-8", request_id="delete", error=None))
        self.reports["client"]["phases"].append(dict(
            name="delete", dispatched=1, completed=1, failed=0, operations=dict(
                DELETE=dict(completed=1, succeeded=1, errors={}))))
        self.append_fourth(kind=DELETE, marker=None)
        self.assertEqual(self.check()["issues"], [])
        self.commands[-1]["key"] = "test/objects/00000001"
        self.assertIn("delete_count_mismatch", self.check()["issues"])

    def test_conflicting_replay_and_incomplete_window(self):
        self.commands.append(dict(self.commands[1], checksum=99))
        self.assertIn("conflicting_command", self.check()["issues"])
        evidence = reconcile(self.launch, self.reports, [self.start, *self.commands], 1)
        self.assertIn("incomplete_end_watermark", evidence["issues"])


    def test_forced_handoff_requires_both_events_and_the_recovered_generation(self):
        check = runpy.run_path(str(Path(__file__).with_name("check-workload-handoff")))["check"]
        launch = self.launch["client"]
        launch["manifest"]["dataset"].update(objects=1, object_bytes=8192)
        launch["schedule"]["concurrency"] = 1
        launch["schedule"]["phases"][0]["arrivals"] = 1
        del self.rows[1:]
        request = "A" * 16
        self.rows[0].update(request_id=request, error="InternalError")
        self.phase.update(dispatched=1, completed=1, failed=1, operations=dict(
            PUT=dict(completed=1, succeeded=0, errors=dict(InternalError=1))))
        row = dict(self.commands[0], request_id=request)
        runs = dict(foreground=launch["schedule"]["mutation_run"])
        self.start.update(format_version=2, runs=runs)
        self.end.update(format_version=2, runs=runs, before_ns=2_000_000_002, watermark_count=1)
        self.end["heads"][0].update(index=1, hash=row["hash"])
        history = [self.start, row, dict(watermark=0, ordinal=1, epoch=1, index=1, hash=row["hash"]), self.end]
        launches = dict(foreground=launch)
        report = self.reports["client"]
        replay = reconcile(launches, dict(foreground=report), history, 2)
        self.assertEqual(replay["issues"], ["failed_put_published", "unresolved_put"])
        timeline = dict(publications=replay, issues={"publication_" + i: 1 for i in replay["issues"]},
                        client_exits=dict(foreground=1), mutation_runs=runs)
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            for name, data in (("launch", launches), ("foreground", report), ("timeline", timeline)):
                (directory / f"{name}.json").write_text(json.dumps(data))
            (directory / "publications.jsonl").write_text("\n".join(map(json.dumps, history)))
            events, response, body = (directory / n for n in ("events", "response", "body"))
            lines = [f"publication-handoff {e} request={request} epoch=1 pg=0 index=1 checksum=20\n"
                     for e in ("relinquished", "applied")]
            get = dict(Metadata={"argmin-mutation": row["marker"]}, ContentLength=8192)
            response.write_text(json.dumps(get))
            body.write_bytes(b"".join(stream_word(42 + i * STREAM_STEP).to_bytes(8, "little")
                                      for i in range(1024)))
            args = directory, events, response, body
            for invalid in (lines[:1], lines[1:], lines * 2, [lines[0], lines[1].replace("=20", "=21")]):
                events.write_text("".join(invalid))
                with self.assertRaisesRegex(ValueError, "recovery events"):
                    check(*args)
            events.write_text("".join(reversed(lines)))
            self.assertEqual(check(*args)["put_error"], "InternalError")
            # Another trial can have identical publication totals and verdicts.
            other = dict(timeline, mutation_runs={"foreground": "b" * 32})
            missing = dict(timeline)
            del missing["mutation_runs"]
            for invalid in (other, missing):
                (directory / "timeline.json").write_text(json.dumps(invalid))
                with self.assertRaisesRegex(ValueError, "timeline mutation run"):
                    check(*args)
            (directory / "timeline.json").write_text(json.dumps(timeline))
            response.write_text(json.dumps(dict(get, Metadata={"argmin-mutation": "old"})))
            with self.assertRaisesRegex(ValueError, "generation"):
                check(*args)
            response.write_text(json.dumps(get))
            body.write_bytes(bytes(8192))
            with self.assertRaisesRegex(ValueError, "payload"):
                check(*args)

    def test_post_tail_flight_and_queued_head_span_the_matching_publication(self):
        check = runpy.run_path(str(Path(__file__).with_name("check-workload-handoff")))["check_hold"]
        command = self.commands[1]
        heads = self.end["heads"]
        predecessor = dict(dict.fromkeys(ROOTS, 0), pg=0, epoch=1, index=1, hash=command["previous"],
                           version=1, version_after=1, pending=1)
        final = dict(predecessor, **heads[0], version=2, version_after=2)
        flight = dict(metadata_command_recovery_flights_max=1)
        queue = dict(http_head_waiting=1, http_get_active=1, inflight_requests=1)
        held = dict(pgs=[predecessor], runtime=flight)
        waiting = dict(pgs=[predecessor], runtime=dict(flight, **queue))
        applied = dict(pgs=[final], runtime=queue)
        samples = [held, waiting, applied]
        self.assertEqual(check(samples, command, heads, "queue"),
                         dict(held=1, queued=2, queued_after_apply=3))
        self.assertEqual(check([held], command, heads, "flight")["held"], 1)
        # Copy the final PG state into an early probe without changing
        # its HTTP gauges. The original qualifying probes still exist.
        early = dict(held, pgs=[final])
        with self.assertRaisesRegex(ValueError, "index regressed at probe 3"):
            check([held, early, waiting, applied], command, heads, "queue")
        conflict = dict(held, pgs=[dict(predecessor, hash=predecessor["hash"] ^ 1)])
        with self.assertRaisesRegex(ValueError, "conflicting.*hash"):
            check([held, conflict, waiting, applied], command, heads, "queue")
        with self.assertRaisesRegex(ValueError, "epoch"):
            check([held, dict(held, pgs=[dict(final, epoch=2)]), waiting, applied], command, heads, "queue")
        unstable = dict(held, pgs=[dict(final, version_after=3)])
        failed = dict(error="probe_failed")
        self.assertEqual(check([held, unstable, failed, waiting, applied], command, heads, "queue")["queued"], 4)
        with self.assertRaisesRegex(ValueError, "index regressed"):
            check([held, early, unstable, failed, waiting, applied], command, heads, "queue")
        for bad in (dict(pending=0), dict(index=2), dict(hash=0), dict(version_after=2)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "isolated"):
                check([dict(held, pgs=[dict(predecessor, **bad)])], command, heads, "flight")
        for rows in ([waiting, applied], [held, applied], [held, waiting], [held, applied, waiting],
                     [held, waiting, dict(applied, pgs=[dict(final, hash=0)])],
                     [held, waiting, dict(applied, pgs=[dict(final, streams=1)])],
                     [held, waiting, dict(applied, runtime=dict(queue, http_head_waiting=0))]):
            with self.assertRaises(ValueError):
                check(rows, command, heads, "queue")

    def test_request_evidence_is_required_and_bound_to_the_put(self):
        self.start["format_version"] = 2
        self.end.update(format_version=2, watermark_count=1)
        for i, (attempt, row) in enumerate(zip(self.rows, self.commands, strict=True)):
            attempt["request_id"] = row["request_id"] = f"{i:016}"
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=3, hash=self.commands[2]["hash"]))
        self.assertEqual(self.check()["issues"], [])
        first, _, third, _ = self.commands
        first["request_id"], third["request_id"] = third["request_id"], first["request_id"]
        self.assertIn("wrong_request_publication", self.check()["issues"])
        del first["request_id"]
        self.assertIn("uncorrelated_publication", self.check()["issues"])
        first["request_id"] = third["request_id"]
        self.assertIn("duplicate_request_publication", self.check()["issues"])
        self.assertIn("missing_request_publication", self.check()["issues"])
        self.start["format_version"] = self.end["format_version"] = 1
        self.assertIn("unexpected_request_format", self.check()["issues"])

    def test_rejected_delete_requires_request_aware_evidence(self):
        self.launch["client"]["schedule"]["phases"].append(
            dict(name="delete", arrivals=6, workload={"mix": "mixed"}))
        self.rows.append(dict(sequence=8, index=0, op="DELETE", attempt=1,
                              id=self.start["runs"]["client"] + "-8",
                              request_id="D" * 16, error="SlowDown"))
        self.reports["client"]["phases"].append(dict(
            name="delete", dispatched=1, completed=1, failed=1, operations=dict(
                DELETE=dict(completed=1, succeeded=0, errors=dict(SlowDown=1)))))
        self.assertIn("unresolved_delete", self.check()["issues"])
        self.start["format_version"] = 2
        self.end.update(format_version=2, watermark_count=1)
        for i, command in enumerate(self.commands):
            self.rows[i]["request_id"] = command["request_id"] = f"{i:016}"
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=3, hash=self.commands[2]["hash"]))
        self.assertEqual(self.check()["issues"], [])
        self.commands.pop()
        self.append_fourth(kind=DELETE, marker=None, request_id="D" * 16)
        self.commands.append(dict(watermark=0, ordinal=1, epoch=1, index=4, hash=self.commands[3]["hash"]))
        self.assertIn("rejected_delete_published", self.check()["issues"])

    def test_rejected_attempt_cannot_hide_behind_a_successful_retry(self):
        # The client currently disables retries. Exercise the attempt join
        # separately with the same logical ID and two different HTTP IDs.
        key = ("b", self.commands[0]["key"])
        first = dict(self.rows[0], request_id="A" * 16, error="SlowDown")
        retry = dict(first, attempt=2, request_id="B" * 16, error=None)
        attempts = [(key, first), (key, retry)]
        rejected = dict(self.commands[0], request_id=first["request_id"])
        committed = dict(rejected, request_id=retry["request_id"], index=2)
        self.assertEqual(request_issues(attempts, [committed]), set())
        self.assertIn("rejected_put_published", request_issues(attempts, [rejected, committed]))
        self.assertIn("missing_request_publication", request_issues(attempts, [rejected]))

    def test_delete_counts_cannot_mask_the_wrong_request(self):
        key = ("b", self.commands[0]["key"])
        attempts = [(key, dict(self.rows[0], op="DELETE", sequence=i, request_id=f"{i:016}"))
                    for i in range(2)]
        a, b = [dict(self.commands[0], kind=DELETE, marker=None, request_id=r["request_id"])
                for _, r in attempts]
        b["index"] = 2
        self.assertEqual(request_issues(attempts, [a, b]), set())
        self.assertIn("invalid_request_order", request_issues(attempts, [b, a]))
        wrong = dict(b, request_id=a["request_id"])
        issues = request_issues(attempts, [a, wrong])
        self.assertIn("missing_request_publication", issues)
        self.assertIn("duplicate_request_publication", issues)
        attempts[1][1]["error"] = "SlowDown"
        self.assertIn("rejected_delete_published", request_issues(attempts, [a, b]))
        self.assertEqual(request_issues(attempts, [a]), set())


class ReaderTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "metadata.db"
        db = sqlite3.connect(path, isolation_level=None)
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE metadata_command_replica_state
              (singleton, cluster_epoch, applied_log_index, applied_log_hash);
            INSERT INTO metadata_command_replica_state VALUES (0, 1, 10, -1);
            CREATE TABLE metadata_command_terminal_receipts
              (cluster_epoch, pg_id, log_index, log_hash);
            INSERT INTO metadata_command_terminal_receipts VALUES (1, 0, 10, -1);
            CREATE TABLE metadata_command_pending_slot (singleton);
            CREATE TABLE metadata_command_log
              (cluster_epoch, pg_id, log_index, previous_log_hash, log_hash,
               command_checksum, abandoned, command_bytes);
            INSERT INTO metadata_command_log VALUES (1, 0, 11, -1, 123, 5, 0, x'01');
        """)
        self.db = db
        reader = self.reader = History.__new__(History)
        reader.probe = SimpleNamespace(paths=[(path, path.stat())], connections=[db])
        reader.out = io.StringIO()
        reader.runs = {"client": "a" * 32}
        reader.original = "17:42"
        reader.server_identity = lambda: reader.original
        reader.changed = False
        reader.heads = []
        reader.watermark_count = 0
        reader.recovery_timeout = 30
        self.decoded = dict(epoch=1, pg=0, index=11, checksum=5, hash=123, kind="ReserveObjectGeneration")
        reader.decoder = SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO())

    def test_socket_reader_retains_observations_after_missing_final_row(self):
        self.reader.format_version = 5
        self.reader.sample("start")
        self.db.execute("UPDATE metadata_command_replica_state SET applied_log_index=12, applied_log_hash=456")
        self.reader.decoder.stdout = io.BytesIO(json.dumps(self.decoded).encode())
        self.reader.sample("end", 1, {"foreground": {"error": "PayloadMismatch"}}, {"attempts": 3})
        end = json.loads(self.reader.out.getvalue().splitlines()[-1])
        self.assertEqual(end["reader_error"], "scan_failed")
        self.assertEqual(end["heads"], [])
        self.assertEqual(end["recovery"], {"attempts": 3})
        self.assertEqual(end["rejection_reads"]["foreground"]["error"], "PayloadMismatch")

    def test_applied_boundary_and_signed_hash(self):
        self.reader.sample("start")
        self.reader.sample()
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.reader.decoder.stdin.getvalue(), b"")
        self.db.execute("UPDATE metadata_command_replica_state SET applied_log_index=11, applied_log_hash=123")
        self.reader.decoder.stdout = io.BytesIO(json.dumps(self.decoded).encode())
        self.reader.sample("end", 1)
        start, command, mark, end = map(json.loads, self.reader.out.getvalue().splitlines())
        self.assertEqual(start["heads"][0]["hash"], 2**64 - 1)
        self.assertEqual(command, dict(self.decoded, previous=2**64 - 1))
        self.assertEqual(start["format_version"], 4)
        self.assertEqual(end["format_version"], 4)
        self.assertEqual(end["rejection_reads"], {})
        self.assertEqual(end["watermark_count"], 1)
        self.assertEqual(mark, dict(watermark=0, ordinal=1, epoch=1, index=11, hash=123, pending=0))
        self.assertEqual(end["heads"][0]["hash"], 123)
        self.assertFalse(self.db.in_transaction)

    def test_replacement_or_missing_server_invalidates_unchanged_databases(self):
        self.reader.sample("start")
        self.reader.server_identity = lambda: "17:99"
        self.reader.sample()
        # A transient process change still fails even if the PID file
        # points to the original process again by the closing snapshot.
        self.reader.server_identity = lambda: self.reader.original
        self.reader.sample("end", 1)
        start, end = map(json.loads, self.reader.out.getvalue().splitlines())
        self.assertEqual(start["heads"], end["heads"])
        self.assertTrue(end["server_changed"])
        self.assertEqual(start["server_identity"], end["server_identity"])

    def test_server_checked_after_last_snapshot(self):
        self.reader.sample("start")
        self.reader.server_identity = lambda: None
        self.reader.sample("end", 1)
        end = json.loads(self.reader.out.getvalue().splitlines()[-1])
        self.assertIsNone(end["server_identity"])
        self.assertTrue(end["server_changed"])

    def test_initial_hash_checked_against_compacted_receipt(self):
        self.db.execute("UPDATE metadata_command_terminal_receipts SET log_hash=42")
        with self.assertRaisesRegex(ValueError, "initial publication hash"):
            self.reader.sample("start")

    def test_intermediate_hash_mismatch_stops_at_first_bad_snapshot(self):
        self.reader.sample("start")
        self.db.execute("UPDATE metadata_command_replica_state SET applied_log_index=11, applied_log_hash=999")
        self.reader.decoder.stdout = io.BytesIO(json.dumps(self.decoded).encode())
        with self.assertRaisesRegex(ValueError, "applied publication hash mismatch"):
            self.reader.sample()
        self.assertEqual(self.reader.heads[0]["index"], 10)
        self.assertFalse(self.db.in_transaction)
        mark = json.loads(self.reader.out.getvalue().splitlines()[-1])
        self.assertEqual(mark["hash"], 999)

    def test_missing_advanced_row_cannot_be_credited_from_receipt(self):
        self.reader.sample("start")
        self.db.execute("UPDATE metadata_command_replica_state SET applied_log_index=11, applied_log_hash=123")
        self.db.execute("INSERT INTO metadata_command_terminal_receipts VALUES (1, 0, 11, 123)")
        self.db.execute("DELETE FROM metadata_command_log")
        with self.assertRaisesRegex(ValueError, "missing applied publication row"):
            self.reader.sample()
        self.assertEqual(self.reader.heads[0]["index"], 10)

    def test_pending_and_wrong_command_identity(self):
        self.db.execute("INSERT INTO metadata_command_pending_slot VALUES(0)")
        with self.assertRaisesRegex(ValueError, "pending"):
            self.reader.sample("start")
        self.assertFalse(self.db.in_transaction)
        self.db.execute("DELETE FROM metadata_command_pending_slot")
        self.reader.sample("start")
        self.db.execute("UPDATE metadata_command_replica_state SET applied_log_index=11, applied_log_hash=123")
        for field in ("pg", "epoch", "index", "hash", "checksum"):
            self.reader.decoder.stdout = io.BytesIO(json.dumps(dict(self.decoded, **{field: 99})).encode())
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "identity or checksum"):
                self.reader.sample()
