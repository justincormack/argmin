# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from copy import deepcopy
import sqlite3
import unittest

from _workload_log import reclaim_snapshot, root_digest
from _workload_reclaims import DELETE, PUT, REMOVE, Ledger, reconcile


class ReclaimTests(unittest.TestCase):
    def setUp(self):
        self.key = "trial/objects/00000000"
        self.root = ("bucket", self.key, 1)
        self.route = dict(pg=0, actors=[1, 3])
        self.start = dict(live=[self.root], reclaims=root_digest([]))
        self.final = dict(live=[("bucket", self.key, 2)], reclaims=root_digest([]))
        self.put = dict(kind=PUT, pg=0, index=1, bucket="bucket", key=self.key,
                        reclaim=dict(retired=1, generation=2))
        self.remove = dict(kind=REMOVE, pg=0, index=2, reclaim=dict(bucket="bucket", key=self.key, removed=1))
        first = dict(watermark=0, reclaims=root_digest([self.root]))
        last = dict(watermark=0, reclaims=root_digest([]))
        start = dict(boundary="start", heads=[self.start])
        end = dict(boundary="end", heads=[self.final])
        inactive = dict(heads=[dict(live=[], reclaims=root_digest([]))])
        self.replicas = [dict(rows=deepcopy(rows)) for rows in (
            [start, self.put, first, self.remove, last, end],
            [inactive, inactive],
            [start, self.put, self.remove, last, end])]
        member = dict(dataset=dict(bucket="bucket", objects=1), namespace="trial")
        audit = dict(openings=[r["rows"][0] for r in self.replicas])
        self.launch = dict(plan=dict(members=[member]), publication_audit=audit)

    def check(self):
        return reconcile(self.launch, [self.route], self.replicas)

    def test_count_once_across_different_replica_batches(self):
        self.assertEqual(self.check(), dict(created=1, removed=1, remaining=0, removal_copies=2,
                                            pgs=[dict(created=1, removed=1, remaining=0, peak=1)]))

    def test_repeated_put_delete_cleanup_on_both_actors_restores_same_state(self):
        delete = dict(self.put, kind=DELETE, reclaim=dict(retired=1))
        cycle = [
            dict(self.put, index=113, reclaim=dict(retired=None, generation=7)),
            dict(delete, index=122, reclaim=dict(retired=7)),
            dict(self.remove, index=124, reclaim=dict(self.remove["reclaim"], removed=7)),
        ]
        for i in (0, 2):
            rows = self.replicas[i]["rows"]
            rows[-1]["heads"][0]["live"] = []
            rows[1:-2] = [delete, self.remove, *cycle]
        self.assertEqual(self.check()["removed"], 2)
        # Neither the final inventory nor the root digest changes.
        for i in (0, 2):
            self.replicas[i]["rows"][-2:-2] = cycle
        with self.assertRaisesRegex(ValueError, "repeated"):
            self.check()

    def test_wrong_intermediate_root_at_unchanged_depth(self):
        self.replicas[0]["rows"][2]["reclaims"] = root_digest([("bucket", self.key, 3)])
        with self.assertRaisesRegex(ValueError, "roots disagree"):
            self.check()

    def test_wrong_starting_generation_on_one_actor(self):
        self.replicas[2]["rows"][0]["heads"][0]["live"] = [("bucket", self.key, 7)]
        with self.assertRaisesRegex(ValueError, "initial generations"):
            self.check()

    def test_missing_snapshots_or_wrong_final_generation(self):
        rows = self.replicas[2]["rows"]
        for row, key in ((rows[0]["heads"][0], "live"), (rows[1], "reclaim"),
                         (rows[3], "reclaims"), (rows[4]["heads"][0], "reclaims")):
            value = row.pop(key)
            with self.assertRaises(KeyError):
                self.check()
            row[key] = value
        rows[-1]["heads"][0]["live"] = [self.root]
        with self.assertRaisesRegex(ValueError, "final live"):
            self.check()

    def test_outstanding_root_survives_the_window(self):
        for i in (0, 2):
            rows = self.replicas[i]["rows"]
            rows[-1]["heads"][0]["reclaims"] = root_digest([self.root])
            rows[2:-1] = [dict(watermark=0, reclaims=root_digest([self.root]))]
        self.assertEqual(self.check()["remaining"], 1)

    def test_delete_generation_reuse_requires_prior_cleanup(self):
        delete = dict(self.put, kind=DELETE, reclaim=dict(retired=1))
        create = dict(self.put, reclaim=dict(retired=None, generation=1))
        owners = {self.root[:2]: 0}
        ledger = Ledger(self.start)
        ledger.apply(delete, owners)
        with self.assertRaisesRegex(ValueError, "still awaiting"):
            ledger.apply(create, owners)
        ledger.apply(self.remove, owners)
        ledger.apply(create, owners)
        ledger.apply(delete, owners)
        ledger.apply(self.remove, owners)
        self.assertEqual(ledger.removed, 2)
        with self.assertRaisesRegex(ValueError, "without a durable root"):
            ledger.apply(self.remove, owners)

    def test_wrong_retirement_or_seed(self):
        for bad in (None, True, 0, 3):
            self.replicas[0]["rows"][1]["reclaim"]["retired"] = bad
            with self.assertRaises(ValueError):
                self.check()
        self.replicas[0]["rows"][1] = self.put
        self.replicas[1]["rows"][0]["heads"][0]["live"] = [self.root]
        with self.assertRaisesRegex(ValueError, "misplaced"):
            self.check()

    def test_snapshot_filters_live_inventory_but_counts_all_reclaims(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE objects (bucket, key, generation_id);
            CREATE TABLE object_segments_reclaims (bucket, key, generation_id);
            INSERT INTO objects VALUES ('bucket','trial/objects/00000000',2),
                ('bucket','trial/owner',1), ('other','trial/objects/00000000',1);
            INSERT INTO object_segments_reclaims VALUES ('other','key',3), ('bucket','trial/objects/00000000',1);
        """)
        members = [("bucket", "trial")]
        expected = root_digest([self.root, ("other", "key", 3)])
        self.assertEqual(reclaim_snapshot(db, members, None), dict(reclaims=expected))
        self.assertEqual(reclaim_snapshot(db, members, "start"),
                         dict(live=[["bucket", self.key, 2]], reclaims=expected))
