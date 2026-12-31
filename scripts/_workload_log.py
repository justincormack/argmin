# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Poll a local replica and retain only decoded command projections."""

import base64
import hashlib
import json
import subprocess

MASK = (1 << 64) - 1
STATE = """
SELECT cluster_epoch, applied_log_index, applied_log_hash,
       EXISTS(SELECT 1 FROM metadata_command_pending_slot)
FROM metadata_command_replica_state WHERE singleton = 0
"""
ANCHOR = """
SELECT log_hash FROM metadata_command_log
WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
UNION ALL
SELECT log_hash FROM metadata_command_terminal_receipts
WHERE cluster_epoch = ?1 AND pg_id = ?2 AND log_index = ?3
"""
TAIL = """
SELECT log_index, previous_log_hash, log_hash, command_checksum, abandoned, command_bytes
FROM metadata_command_log WHERE cluster_epoch = ? AND pg_id = ?
AND log_index > ? AND log_index <= ? ORDER BY log_index
"""


def root_digest(roots):
    # Keep the evidence bounded even when many roots survive a watermark.
    data = json.dumps(sorted(roots), separators=(",", ":")).encode()
    return dict(count=len(roots), sha256=hashlib.sha256(data).hexdigest())


def reclaim_snapshot(db, members, boundary):
    roots = db.execute("SELECT bucket, key, generation_id FROM object_segments_reclaims").fetchall()
    state = dict(reclaims=root_digest(roots))
    if boundary:
        state["live"] = []
        for bucket, namespace in members:
            prefix = namespace + "/objects"
            rows = db.execute("""SELECT bucket, key, generation_id FROM objects
                                 WHERE bucket=? AND key>=? AND key<? ORDER BY key""",
                              (bucket, prefix + "/", prefix + "0"))
            state["live"].extend(map(list, rows))
    return state


class LogReader:
    reclaim_members = None

    def open_log(self, stack, decoder):
        args = [decoder]
        if self.reclaim_members:
            args.append("--reclaim-history")
        self.decoder = stack.enter_context(subprocess.Popen(
            args, stdin=subprocess.PIPE, stdout=subprocess.PIPE))
        self.heads = []
        self.watermark_count = 0

    def scan(self, boundary=None):
        heads = []
        for pg, db in enumerate(self.probe.connections):
            path, original = self.probe.paths[pg]
            current = path.stat()
            if (current.st_dev, current.st_ino) != (original.st_dev, original.st_ino):
                raise ValueError(f"publication database replaced in PG {pg}")
            # Read the watermark and rows under one short snapshot. Release
            # it before decoding so the collector never pins a recording run.
            db.execute("BEGIN")
            try:
                epoch, index, digest, pending = db.execute(STATE).fetchone()
                heads.append(dict(epoch=epoch, index=index, hash=digest & MASK, pending=pending))
                if self.reclaim_members and (boundary or self.heads[pg]["index"] != index):
                    heads[pg].update(reclaim_snapshot(db, self.reclaim_members, boundary))
                if boundary == "start":
                    if pending:
                        raise ValueError(f"pending command before workload in PG {pg}")
                    # A checkpoint may already have compacted the initial
                    # position. Only its hash is needed to anchor the window.
                    anchors = db.execute(ANCHOR, (epoch, pg, index)).fetchall() if index else [(0,)]
                    if not anchors or any(h != digest for (h,) in anchors):
                        raise ValueError(f"invalid initial publication hash in PG {pg} at {index}")
                    continue
                old = self.heads[pg]
                if epoch != old["epoch"] or index < old["index"]:
                    raise ValueError(f"publication history reset in PG {pg}")
                if old["index"] == index:
                    if old["hash"] != digest & MASK:
                        raise ValueError(f"publication hash changed at fixed index in PG {pg}")
                    continue
                rows = db.execute(TAIL, (epoch, pg, old["index"], index)).fetchall()
            finally:
                db.rollback()
            applied_hash = None
            for n, previous, stored, checksum, abandoned, data in rows:
                previous &= MASK
                self.decoder.stdin.write(str(previous).encode() + b" " + base64.b64encode(data) + b"\n")
                self.decoder.stdin.flush()
                row = json.loads(self.decoder.stdout.readline())
                if ((row["epoch"], row["pg"], row["index"], row["hash"], row["checksum"],
                     row["kind"] == "Abandoned") != (epoch, pg, n, stored & MASK, checksum & MASK, abandoned)):
                    raise ValueError(f"command identity or checksum mismatch in PG {pg} at {n}")
                if n == index:
                    applied_hash = row["hash"]
                print(json.dumps(dict(row, previous=previous)), file=self.out)
            # Persist the observation before accepting a new cursor. A later
            # valid advance must never erase this snapshot's discrepancy.
            self.watermark_count += 1
            watermark = dict(heads[pg], watermark=pg, ordinal=self.watermark_count)
            watermark.pop("live", None)
            print(json.dumps(watermark), file=self.out)
            if applied_hash is None:
                raise ValueError(f"missing applied publication row in PG {pg} at {index}")
            if applied_hash != digest & MASK:
                raise ValueError(f"applied publication hash mismatch in PG {pg} at {index}")
        self.heads = heads
        return heads
