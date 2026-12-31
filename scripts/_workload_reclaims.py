# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Reconcile segmented generation retirements on a static, freshly seeded fixture."""

from _workload_log import root_digest
from _workload_publications import DELETE, PUT

REMOVE = "DeleteObjectPayloadReclaim"


def generation(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("invalid generation")
    return value


def inventory(head):
    live = {}
    for bucket, key, version in head["live"]:
        if (bucket, key) in live:
            raise ValueError("duplicate live key")
        live[bucket, key] = generation(version)
    return live


def check_roots(row, roots):
    observed = row["reclaims"]
    if type(observed["count"]) is not int or observed != root_digest(roots):
        raise ValueError("reclaim roots disagree with applied history")


def initial_keys(launch, routes):
    """Every prepared key must start live on exactly its acting replicas."""
    members = launch["plan"]["members"]
    expected = {(m["dataset"]["bucket"], f'{m["namespace"]}/objects/{i:08}')
                for m in members for i in range(m["dataset"]["objects"])}
    owners = {}
    seeded = {}
    for node, opening in enumerate(launch["publication_audit"]["openings"], 1):
        for route, head in zip(routes, opening["heads"], strict=True):
            check_roots(head, set())
            live = inventory(head)
            pg = route["pg"]
            if node in route["actors"]:
                if seeded.setdefault(pg, live) != live:
                    raise ValueError("replicas disagree on initial generations")
            elif live:
                raise ValueError("misplaced seeded key")
            for key in live:
                if owners.setdefault(key, pg) != pg:
                    raise ValueError("key seeded on multiple PGs")
    if owners.keys() != expected:
        raise ValueError("wrong initial reclaim dataset")
    return owners


class Ledger:
    def __init__(self, head):
        self.live = inventory(head)
        self.roots = set()
        self.created = self.removed = self.peak = 0

    def apply(self, row, owners):
        kind = row["kind"]
        event = row["reclaim"]
        if kind == REMOVE:
            root = (event["bucket"], event["key"], generation(event["removed"]))
            if root not in self.roots:
                raise ValueError("cleanup without a durable root")
            self.roots.remove(root)
            self.removed += 1
        elif kind in (PUT, DELETE):
            key = row["bucket"], row["key"]
            if owners.get(key) != row["pg"]:
                raise ValueError("publication outside seeded PG")
            old = self.live.pop(key, None)
            retired = event["retired"]
            if retired is not None:
                generation(retired)
            if old != retired or (kind == DELETE and old is None):
                raise ValueError("wrong retired generation")
            if old is not None:
                self.roots.add((*key, old))
                self.created += 1
                self.peak = max(self.peak, len(self.roots))
            if kind == PUT:
                new = generation(event["generation"])
                if (*key, new) in self.roots:
                    raise ValueError("published a generation still awaiting reclaim")
                self.live[key] = new
        elif event is not None or kind not in ("ReserveObjectGeneration", "ReleaseObjectGeneration", "Abandoned"):
            raise ValueError("unsupported reclaim history")

    def finish(self, head):
        check_roots(head, self.roots)
        if inventory(head) != self.live:
            raise ValueError("wrong final live generations")
        return dict(created=self.created, removed=self.removed, remaining=len(self.roots), peak=self.peak)


def reconcile(launch, routes, evidence):
    owners = initial_keys(launch, routes)
    # The publication verifier checks the hash chain and command equality
    # across actors. Batches can differ, so check every replica's own cuts.
    logical = [None] * len(routes)
    copies = 0
    for node, replica in enumerate(evidence, 1):
        rows = replica["rows"]
        ledgers = [Ledger(h) for h in rows[0]["heads"]]
        # Publication replay collapses identical positions. This pass uses
        # the raw stream to check each watermark, so reject repeats before
        # they can retire and remove the same generation a second time.
        last_index = [0] * len(ledgers)
        for row in rows[1:-1]:
            if "watermark" in row:
                check_roots(row, ledgers[row["watermark"]].roots)
            else:
                pg = row["pg"]
                if row["index"] <= last_index[pg]:
                    raise ValueError("repeated or out-of-order reclaim command position")
                last_index[pg] = row["index"]
                ledgers[pg].apply(row, owners)
        for pg, ledger in enumerate(ledgers):
            stats = ledger.finish(rows[-1]["heads"][pg])
            if node in routes[pg]["actors"]:
                copies += stats["removed"]
                if logical[pg] is not None and logical[pg] != stats:
                    raise ValueError("reclaim replicas disagree")
                logical[pg] = stats
    totals = {k: sum(pg[k] for pg in logical) for k in ("created", "removed", "remaining")}
    return dict(**totals, removal_copies=copies, pgs=logical)
