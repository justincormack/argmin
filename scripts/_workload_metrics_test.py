# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import os
from pathlib import Path
import socket
import tempfile
import time
import unittest
from urllib.parse import urlsplit

from _workload_metrics import Frontend, Unavailable, decode, require_listener, verify, verify_capture
from _workload_recovery import GAUGES, ROOTS


BODY = b''.join(f'{key} 0\n'.encode() for key in GAUGES)


def reply(body=BODY, status=b'200 OK'):
    return (b'HTTP/1.1 ' + status + b'\r\nContent-Type: text/plain; charset=utf-8\r\n'
            + b'Content-Length: ' + str(len(body)).encode() + b'\r\n\r\n' + body)


class MetricsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / 'metrics.sock'
        self.listener = socket.socket(socket.AF_UNIX)
        self.addCleanup(self.listener.close)
        self.listener.bind(str(self.path))
        self.path.chmod(0o600)
        self.listener.listen()
        self.listener.settimeout(2)
        self.identity = f'{os.getpid()}:123'
        self.frontend = Frontend(self.path, self.identity, lambda: self.identity)

    def test_exact_gauge_contract(self):
        self.assertEqual(decode(reply()), dict.fromkeys(GAUGES, 0))
        with self.assertRaises(Unavailable):
            decode(reply(b'', b'503 Service Unavailable'))
        for raw in (reply(BODY, b'503 Service Unavailable'), reply(BODY[:100]),
                    reply(BODY + b'inflight_requests 0\n'), reply(BODY + b'extra 0\n'),
                    reply(BODY.replace(b' 0', b' -1')), reply(BODY.replace(b' 0', b' 18446744073709551616', 1)),
                    reply().replace(b'Content-Length:', b'Content-Length: 0\r\nContent-Length:'),
                    reply()[:-1], reply() + b'x', reply().replace(b'200 OK', b'302 Found')):
            with self.assertRaises(ValueError):
                decode(raw)

    def test_each_read_connects_again_and_checks_process_after_scrape(self):
        def serve():
            for value in (b'1', b'0', b'0'):
                with self.listener.accept()[0] as peer:
                    self.assertTrue(peer.recv(1024).startswith(b'GET /v1/metrics HTTP/1.1'))
                    peer.sendall(reply(BODY.replace(b'inflight_requests 0', b'inflight_requests ' + value)))
                    if value == b'0' and changed:
                        self.identity = f'{os.getpid()}:124'
        changed = False
        with ThreadPoolExecutor(1) as pool:
            worker = pool.submit(serve)
            self.assertEqual(self.frontend.read()['inflight_requests'], 1)
            self.assertEqual(self.frontend.read()['inflight_requests'], 0)
            changed = True
            self.assertEqual(self.frontend.observe()[1]['status'], 'invalid')
            worker.result()

    def test_rejects_wrong_peer_and_replacement_socket(self):
        other = f'{os.getpid()+1}:123'
        with self.assertRaisesRegex(ValueError, 'peer'):
            Frontend(self.path, other, lambda: other).read()
        self.path.unlink()
        with socket.socket(socket.AF_UNIX) as replacement:
            replacement.bind(str(self.path))
            self.path.chmod(0o600)
            with self.assertRaisesRegex(ValueError, 'identity changed'):
                self.frontend.read()

    def test_listener_belongs_to_selected_server(self):
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen()
            endpoint = urlsplit(f'http://127.0.0.1:{listener.getsockname()[1]}')
            require_listener(os.getpid(), endpoint)
        with self.assertRaisesRegex(ValueError, 'does not own'):
            require_listener(os.getpid(), endpoint)

    def test_elapsed_budget_prevents_even_the_first_connection(self):
        with self.assertRaises(TimeoutError):
            self.frontend.read(time.monotonic_ns() - 1)
        self.listener.setblocking(False)
        with self.assertRaises(BlockingIOError):
            self.listener.accept()

    def test_replay_orders_exit_and_recovery_against_periodic_activity(self):
        source = self.frontend.source
        head = dict(epoch=1, index=2, hash=3)
        pg = dict(head, pg=0, version=1, version_after=1, **dict.fromkeys(ROOTS, 0))
        gauges = dict.fromkeys(GAUGES, 0)

        def probe(t):
            return dict(source=source, before_ns=t, after_ns=t+3, runtime=gauges, pgs=[pg],
                        scrape=dict(source=source, before_ns=t+1, after_ns=t+2, status='ok'))

        def periodic(t, clients):
            return dict(mono_us=t//1000, uncertainty_us=1, server=dict(identity=self.identity),
                        scrape=probe(t)['scrape'], metrics=gauges, scrape_error=None, clients=clients)

        start = dict(heads=[head], server_identity=self.identity, recovery=probe(10),
                     before_ns=15, after_ns=16, recovery_timeout=1, runs={'foreground': 'id'},
                     format_version=5)
        second = 10**9
        rows = [periodic(5, {}), periodic(8*second, {'foreground': {}}), periodic(10*second+5, {})]
        timeline = dict(metrics_source=source, available_gauges=list(GAUGES), host=dict(node=source['host']),
                        mutation_runs=start['runs'], setup=probe(1), samples=rows)

        def check(exit_time, expected):
            tail = exit_time + second
            recovery = dict(start_ns=tail, attempts=1, previous=[], last=probe(tail+1),
                            confirmation=probe(tail+6))
            end = dict(before_ns=tail+10, exited_ns=exit_time, heads=[head], recovery=recovery)
            directory = self.path.parent
            if start['format_version'] == 6:
                recovery.pop('previous')
                record = dict(ordinal=1, sample=recovery.pop('last'))
                (directory / 'recovery.jsonl').write_text(json.dumps(record)+'\n')
            (directory / 'raw.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
            issues = set()
            summary, _, _ = verify_capture(start, end, tail, source, directory, timeline, issues)
            self.assertEqual(summary['status'], expected)
            self.assertEqual(issues, set() if expected == 'idle' else {'invalid_socket_timeline'})

        check(10*second, 'idle')
        check(5*second, 'invalid')  # the entire closing window shifted five seconds earlier
        check(7*second + second//2, 'invalid')  # client still active during the tail
        start['format_version'] = 6
        for row in rows:
            row['exited_ns'] = None
        rows[2]['exited_ns'] = 10*second
        check(10*second, 'idle')
        check(10*second-1, 'invalid')  # ordering alone cannot catch a shifted exit within the same tick
        rows[2] = dict(periodic(11*second+1, {}), exited_ns=10*second)
        check(10*second, 'invalid')  # final scrape after recovery began

    def test_replay_binds_every_attempt_and_rejects_missing_busy_evidence(self):
        source = self.frontend.source
        head = dict(epoch=1, index=2, hash=3)
        pg = dict(head, pg=0, version=1, version_after=1, **dict.fromkeys(ROOTS, 0))

        def sample(t, status='ok'):
            row = dict(source=source, before_ns=t, after_ns=t+3,
                       scrape=dict(source=source, before_ns=t+1, after_ns=t+2, status=status))
            if status == 'ok':
                row.update(pgs=[pg], runtime=dict.fromkeys(GAUGES, 0))
            else:
                row['error'] = 'probe_failed'
            return row

        start = dict(heads=[head], server_identity=self.identity, recovery=sample(1),
                     before_ns=5, recovery_timeout=1)
        busy = sample(15)
        busy['runtime']['http_put_waiting'] = 1
        wait = dict(start_ns=10, attempts=3, previous=[sample(10, 'unavailable'), busy],
                    last=sample(20), confirmation=sample(25))
        end = dict(before_ns=30, heads=[head], recovery=wait)

        def verdict():
            return verify(start, end, 10, source)[0]

        self.assertEqual(verdict(), dict(status='idle', attempts=3, elapsed_us=0, unavailable=1))
        path = self.path.parent / 'recovery.jsonl'
        records = [json.dumps(dict(ordinal=i, sample=row))+'\n'
                   for i, row in enumerate([*wait['previous'], wait['last']], 1)]
        closing = dict(end, recovery=dict(start_ns=10, attempts=3, confirmation=wait['confirmation']))

        def streamed():
            return verify(start, closing, 10, source, path)[0]

        self.assertEqual(streamed()['status'], 'invalid')
        path.write_text(''.join(records))
        self.assertEqual(streamed(), verdict())
        for altered in (records[1:], records[:-1], records[::-1], records + records[-1:], ['{']):
            path.write_text(''.join(altered))
            self.assertEqual(streamed()['status'], 'invalid')

        for probe in [start['recovery'], *wait['previous'], wait['last'], wait['confirmation']]:
            for key in ('server', 'host', 'boot_id', 'uid', 'path', 'inode', 'schema', 'capture'):
                probe['scrape']['source'] = dict(source, **{key: 'substituted'})
                self.assertEqual(verdict()['status'], 'invalid', key)
            probe['scrape']['source'] = source
        wait['previous'].pop()
        self.assertEqual(verdict()['status'], 'invalid')
        wait['previous'].append(deepcopy(busy))
        wait['previous'][1]['scrape']['after_ns'] = 25
        self.assertEqual(verdict()['status'], 'invalid')
        wait['previous'][1] = sample(15)
        self.assertEqual(verdict()['status'], 'invalid')
