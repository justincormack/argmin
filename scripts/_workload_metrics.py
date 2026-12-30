# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Bounded Linux client for the private frontend gauge schema."""

import ipaddress
import json
import os
from itertools import zip_longest
from pathlib import Path
import platform
import re
import socket
import stat
import struct
import sys
import time

import _workload_recovery as recovery
from _workload_recovery import GAUGES


STREAM_VERSION = 6
SCHEMA = '/v1/metrics'
REQUEST = b'GET /v1/metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'
MAX_READ_NS = 2_000_000_000


class Unavailable(Exception):
    """A complete, empty 503 from the expected frontend."""


def decode(raw):
    headers, body = raw.split(b'\r\n\r\n', 1)
    status, *lines = headers.split(b'\r\n')
    if len(headers) > 4096 or len(body) > 1024:
        raise ValueError("oversize metrics response")
    fields = {}
    for line in lines:
        name, value = line.split(b':', 1)
        name = name.lower()
        if not re.fullmatch(rb'[a-z0-9-]+', name) or name in fields:
            raise ValueError("invalid metrics response headers")
        fields[name] = value.strip()
    if b'transfer-encoding' in fields or fields.get(b'content-length') != str(len(body)).encode():
        raise ValueError("invalid metrics framing")
    if status == b'HTTP/1.1 503 Service Unavailable' and not body:
        raise Unavailable
    if (status != b'HTTP/1.1 200 OK' or fields.get(b'content-type') != b'text/plain; charset=utf-8'
            or not body.endswith(b'\n')):
        raise ValueError("invalid metrics response")
    gauges = {}
    for row in body[:-1].decode('ascii').split('\n'):
        key, value = row.split(' ')
        if (key not in GAUGES or key in gauges or not re.fullmatch(r'0|[1-9][0-9]{0,19}', value)
                or int(value) >= 2**64):
            raise ValueError("invalid frontend gauge")
        gauges[key] = int(value)
    if len(gauges) != len(GAUGES):
        raise ValueError("incomplete frontend gauges")
    return gauges


def require_listener(pid, endpoint):
    """Bind the loopback workload target to the standalone server, even for read-only runs."""
    port = endpoint.port or (443 if endpoint.scheme == 'https' else 80)
    targets = {ipaddress.ip_address(entry[4][0]) for entry in socket.getaddrinfo(
        endpoint.hostname, port, type=socket.SOCK_STREAM)}
    if not targets or not all(address.is_loopback for address in targets):
        raise ValueError("private metrics require a loopback S3 endpoint")
    proc = Path('/proc') / str(pid)
    owned = set()
    for fd in (proc / 'fd').iterdir():
        try:
            owned.add(os.readlink(fd))
        except FileNotFoundError:
            continue
    found = False
    for version, table in ((4, 'tcp'), (6, 'tcp6')):
        if not any(ip.version == version for ip in targets):
            continue
        for line in (proc / 'net' / table).read_text().splitlines()[1:]:
            fields = line.split()
            address, number = fields[1].split(':')
            if fields[3] != '0A' or int(number, 16) != port:
                continue
            # Linux procfs prints address words in native byte order.
            raw = b''.join(int(address[i:i+8], 16).to_bytes(4, sys.byteorder)
                           for i in range(0, len(address), 8))
            ip = ipaddress.ip_address(raw)
            if ip in targets or ip.is_unspecified:
                if f"socket:[{fields[9]}]" not in owned:
                    raise ValueError("S3 endpoint has a foreign listener")
                found = True
    if not found:
        raise ValueError("server does not own the S3 listener")


def socket_identity(path):
    parent = path.parent.lstat()
    info = path.lstat()
    if (not path.is_absolute() or path.resolve(strict=True) != path
            or not stat.S_ISDIR(parent.st_mode) or stat.S_IMODE(parent.st_mode) != 0o700
            or not stat.S_ISSOCK(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
            or parent.st_uid != os.geteuid() or info.st_uid != os.geteuid() or info.st_nlink != 1):
        raise ValueError("expected a private, service-owned frontend socket")
    return info.st_dev, info.st_ino


def valid_source(source):
    return (isinstance(source, dict) and set(source) == {
                'schema', 'host', 'boot_id', 'server', 'uid', 'path', 'device', 'inode', 'capture'}
            and all(isinstance(source[k], str) and source[k] for k in
                    ('schema', 'host', 'boot_id', 'server', 'path', 'capture'))
            and source['schema'] == SCHEMA and os.path.isabs(source['path'])
            and os.path.normpath(source['path']) == source['path']
            and re.fullmatch('[0-9a-f]{32}', source['capture']) is not None
            and re.fullmatch('[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}', source['boot_id']) is not None
            and re.fullmatch('[1-9][0-9]*:[0-9]+', source['server']) is not None
            and all(type(source[k]) is int and source[k] >= 0 for k in ('uid', 'device', 'inode'))
            and source['inode'] > 0)


class Frontend:
    def __init__(self, path, identity, current):
        self.path = path
        self.current = current
        self.pid = int(identity.split(':')[0])
        device, inode = socket_identity(path)
        boot_id = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        self.source = dict(schema=SCHEMA, host=platform.node(), boot_id=boot_id,
                           server=identity, uid=os.geteuid(), path=str(path),
                           device=device, inode=inode, capture=os.urandom(16).hex())
        if not valid_source(self.source):
            raise ValueError("invalid frontend identity")
        self.check()

    def check(self):
        if (self.current() != self.source['server']
                or socket_identity(self.path) != (self.source['device'], self.source['inode'])):
            raise ValueError("frontend identity changed")

    def read(self, deadline=None):
        limit = time.monotonic_ns() + MAX_READ_NS
        if deadline is not None:
            limit = min(limit, deadline)

        def budget():
            remaining = limit - time.monotonic_ns()
            if remaining <= 0:
                raise TimeoutError("frontend metrics deadline expired")
            return remaining / 1e9

        self.check()
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(budget())
            client.connect(str(self.path))
            peer = client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize('iII'))
            pid, uid, _ = struct.unpack('iII', peer)
            if pid != self.pid or uid != self.source['uid']:
                raise ValueError("unexpected frontend peer")
            client.settimeout(budget())
            client.sendall(REQUEST)
            raw = bytearray()
            while True:
                client.settimeout(budget())
                chunk = client.recv(4096)
                if not chunk:
                    break
                raw.extend(chunk)
                if len(raw) > 4096 + 4 + 1024:
                    raise ValueError("oversize frontend response")
        self.check()
        budget()
        return decode(bytes(raw))

    def observe(self, deadline=None):
        timing = dict(source=self.source, before_ns=time.monotonic_ns())
        gauges = {}
        try:
            gauges = self.read(deadline)
            timing['status'] = 'ok'
        except Unavailable:
            timing['status'] = 'unavailable'
        except TimeoutError:
            timing['status'] = 'timeout'
        except (OSError, ValueError):
            timing['status'] = 'invalid'
        timing['after_ns'] = time.monotonic_ns()
        return gauges, timing

    def snapshot(self, probe, deadline=None):
        timing = None

        def scrape():
            nonlocal timing
            gauges, timing = self.observe(deadline)
            return gauges

        sample = recovery.snapshot(probe, scrape)
        sample.update(source=self.source, scrape=timing)
        return sample


def valid_gauges(values):
    return (isinstance(values, dict) and set(values) == set(GAUGES)
            and all(type(value) is int and 0 <= value < 2**64 for value in values.values()))


def valid_probe(sample, source, count):
    """All successful reads must fit inside their own SQLite bracket."""
    if not valid_source(sample['source']) or sample['source'] != source:
        return False
    scrape = sample['scrape']
    if scrape is not None:
        if (not recovery.inside(scrape, sample['before_ns'], sample['after_ns'])
                or not valid_source(scrape['source']) or scrape['source'] != source
                or scrape['status'] not in ('ok', 'unavailable', 'timeout')):
            return False
    if 'error' in sample:
        # A database failure can occur before or after a socket read.
        return (sample['error'] == 'probe_failed'
                and set(sample) == {'error', 'before_ns', 'after_ns', 'source', 'scrape'})
    return (scrape is not None and scrape['status'] == 'ok'
            and scrape['after_ns'] - scrape['before_ns'] <= MAX_READ_NS
            and recovery.complete(sample, count) and valid_gauges(sample['runtime']))


def attempts(wait, stream):
    if stream is None:
        if not isinstance(wait['previous'], list):
            raise ValueError
        yield from wait['previous']
        yield wait['last']
        return
    if 'previous' in wait or 'last' in wait:
        raise ValueError
    with stream.open() as rows:
        for ordinal, line in enumerate(rows, 1):
            record = json.loads(line)
            if type(record['ordinal']) is not int or record['ordinal'] != ordinal:
                raise ValueError
            yield record['sample']


def verify(start, end, tail_ns, source, stream=None):
    """Check numbered attempts in order, retaining only the first retry and last observation."""
    try:
        if not valid_source(source) or source['server'] != start['server_identity']:
            raise ValueError
        count = len(start['heads'])
        wait = end['recovery']
        if (type(wait['attempts']) is not int or wait['attempts'] < 1
                or not valid_probe(start['recovery'], source, count)
                or not valid_probe(wait['confirmation'], source, count)):
            raise ValueError
        lower = wait['start_ns']
        first = last = None
        unavailable = 0
        for ordinal, sample in enumerate(attempts(wait, stream), 1):
            if (ordinal > wait['attempts']
                    or not recovery.inside(sample, lower, wait['confirmation']['before_ns'])
                    or not valid_probe(sample, source, count)):
                raise ValueError
            lower = sample['after_ns']
            if (sample['scrape'] or {}).get('status') == 'unavailable':
                unavailable += 1
            if ordinal == wait['attempts']:
                last = sample
            elif recovery.idle(sample):
                raise ValueError
            elif ordinal == 1:
                first = sample
        if last is None:
            raise ValueError
        if first and 'error' in first:
            first = {k: first[k] for k in ('before_ns', 'after_ns', 'error')}
        summary, earliest, latest = recovery.verify(
            start, dict(end, recovery=dict(wait, first_busy=first, last=last)), tail_ns)
        summary['unavailable'] = unavailable
        return summary, earliest, latest
    except (KeyError, TypeError, ValueError, OSError):
        return dict(status='invalid'), tail_ns, end['before_ns']


def valid_timeline(timeline, raw, source, opening, closing):
    if (not valid_source(source) or not valid_source(timeline['metrics_source'])
            or timeline['metrics_source'] != source or timeline['host']['node'] != source['host']
            or timeline['available_gauges'] != list(GAUGES) or not timeline['samples']):
        return False
    setup = timeline['setup']
    if (not valid_probe(setup, source, len(opening['heads'])) or not recovery.idle(setup)
            or not recovery.inside(setup, 0, opening['recovery']['before_ns'])):
        return False
    previous = setup['after_ns']
    exited = closing['exited_ns']
    wait_start = closing['recovery']['start_ns']
    if (type(exited) is not int or type(wait_start) is not int
            or not opening['after_ns'] <= exited <= wait_start <= closing['before_ns']):
        return False
    observed_tail = False
    for index, (sample, saved) in enumerate(zip_longest(raw, timeline['samples'])):
        if not sample or not saved or any(saved.get(k) != v for k, v in sample.items()):
            return False
        reading = sample['scrape']
        lower = (sample['mono_us'] - sample['uncertainty_us']) * 1000
        upper = (sample['mono_us'] + sample['uncertainty_us'] + 1) * 1000
        if (not valid_source(reading['source']) or reading['source'] != source
                or sample['server']['identity'] != source['server']
                or not recovery.inside(reading, max(previous, lower), upper)):
            return False
        # The first scrape precedes the opening history snapshot. All
        # later scrapes finish before the synchronous recovery wait.
        if index == 0:
            if sample['clients'] or reading['after_ns'] > opening['recovery']['before_ns']:
                return False
        elif reading['before_ns'] < opening['after_ns'] or reading['after_ns'] > wait_start:
            return False
        if not isinstance(sample['clients'], dict) or not sample['clients'].keys() <= opening['runs'].keys():
            return False
        if reading['after_ns'] <= exited:
            if observed_tail:
                return False
            marker = None
        elif reading['before_ns'] >= exited and not sample['clients']:
            observed_tail = True
            marker = exited
        else:
            return False
        if opening['format_version'] == STREAM_VERSION:
            observed = sample['exited_ns']
            if type(observed) is not type(marker) or observed != marker or saved['exited_ns'] != marker:
                return False
        if reading['status'] == 'ok':
            if (sample['scrape_error'] is not None or not valid_gauges(sample['metrics'])
                    or reading['after_ns'] - reading['before_ns'] > MAX_READ_NS):
                return False
        elif (reading['status'] not in ('timeout', 'unavailable') or sample['metrics'] != {}
              or sample['scrape_error'] != reading['status']):
            return False
        previous = reading['after_ns']
    return observed_tail


def verify_capture(start, end, tail_ns, source, directory, timeline, issues):
    stream = None
    if start['format_version'] == STREAM_VERSION:
        if directory is None:
            return dict(status='invalid'), tail_ns, end['before_ns']
        stream = directory / 'recovery.jsonl'
    summary, earliest, latest = verify(start, end, tail_ns, source, stream)
    if directory is not None:
        try:
            with (directory / 'raw.jsonl').open() as raw:
                valid = (timeline['mutation_runs'] == start['runs']
                         and valid_timeline(timeline, map(json.loads, raw), source, start, end))
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            valid = False
        if not valid:
            issues.add('invalid_socket_timeline')
            summary['status'] = 'invalid'
    return summary, earliest, latest
