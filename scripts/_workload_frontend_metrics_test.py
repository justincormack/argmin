# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

from pathlib import Path
import runpy
import socket
import time
import unittest

from _workload_recovery import GAUGES


CHECK = runpy.run_path(str(Path(__file__).with_name('check-frontend-metrics')))
IDLE = b'HTTP/1.1 200 OK\r\n\r\n' + b''.join(f'{name} 0\n'.encode() for name in GAUGES)
BUSY = b'HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n'


class FrontendMetricsTests(unittest.TestCase):
    def pair(self):
        client, peer = socket.socketpair()
        self.addCleanup(client.close)
        self.addCleanup(peer.close)
        return client, peer

    def replies(self, *responses):
        clients = []
        for raw in responses:
            client, peer = self.pair()
            peer.sendall(raw)
            peer.shutdown(socket.SHUT_WR)
            clients.append(client)
        return clients

    def test_contention_requires_at_least_one_complete_idle_response(self):
        check = CHECK['check_queued']
        check(self.replies(BUSY, IDLE, BUSY), time.monotonic() + 5)
        with self.assertRaisesRegex(RuntimeError, 'no queued probe'):
            check(self.replies(BUSY, BUSY), time.monotonic() + 5)
        for invalid in (BUSY + b'x', BUSY.replace(b'Length: 0', b'Length: 1'),
                        BUSY.replace(b'503', b'500'), IDLE.replace(b' 0', b' 1')):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                check(self.replies(IDLE, invalid), time.monotonic() + 5)

    def test_one_released_slot_cannot_mask_three_stalled_connections(self):
        clients, peers = zip(*(self.pair() for _ in range(4)))
        peers[0].close()
        with self.assertRaisesRegex(RuntimeError, 'deadline exceeded'):
            CHECK['wait_for_expiry'](clients, time.monotonic() + 0.2)
        for peer in peers[1:]:
            peer.settimeout(1)
            self.assertEqual(peer.recv(1), b'a')
            peer.close()

    def test_expiry_accepts_four_closed_connections(self):
        clients, peers = zip(*(self.pair() for _ in range(4)))
        for peer in peers:
            peer.close()
        CHECK['wait_for_expiry'](clients, time.monotonic() + 5)
