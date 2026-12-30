# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

import os
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from _workload_socket_dir import check_run, prepare


class SocketDirectory(unittest.TestCase):
    def test_create_and_reuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            sockets = Path(tmp) / 'new' / 'sockets'
            prepare(sockets)
            before = sockets.stat()
            self.assertEqual(stat.S_IMODE(before.st_mode), 0o700)
            prepare(sockets)
            self.assertEqual(before.st_ino, sockets.stat().st_ino)

    def test_launcher_rejects_unsafe_reuse_without_touching_target(self):
        for link in (False, True):
            with self.subTest(link=link), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                sockets = root / 'sockets'
                target = root / 'target' if link else sockets
                target.mkdir()
                target.chmod(0o755)
                (target / 'sentinel').write_text('original')
                if link:
                    sockets.symlink_to(target)
                before = target.stat()
                launcher = Path(__file__).with_name('uat-s3-tests')
                result = subprocess.run([launcher, '--binary', '/bin/false', '--data-dir', root],
                                        text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Cannot prepare private socket directory', result.stderr)
                self.assertEqual(target.stat().st_ino, before.st_ino)
                self.assertEqual(target.stat().st_mode, before.st_mode)
                self.assertEqual(sockets.is_symlink(), link)
                self.assertEqual((target / 'sentinel').read_text(), 'original')
                self.assertFalse((root / 'logs').exists())

    def test_multihost_cleanup_only_removes_exclusively_created_runs(self):
        for metrics in (False, True):
            with self.subTest(metrics=metrics), tempfile.TemporaryDirectory() as tmp:
                self.check_multihost_cleanup(Path(tmp), metrics)

    def check_multihost_cleanup(self, root, metrics):
        # Execute the launcher against three local trees. Set up collisions
        # on hosts two and three before provisioning starts on host one.
        ssh = root / 'ssh'
        ssh.write_text(r'''#!/bin/bash
set -eu
umask 077
host="${@: -2:1}"
command="${@: -1}"
if [[ "$command" == 'cat /etc/machine-id' ]]; then
    printf '%032d\n' "$host"
    exit
fi
if [[ ! -e "$TMPDIR/1" ]]; then
    local_run=("$TMPDIR"/argmin-multihost-raft-*)
    name="${local_run[0]##*/}"
    for n in 2 3; do
        mkdir -p "$TMPDIR/$n/$name"
        chmod 755 "$TMPDIR/$n/$name"
        echo original > "$TMPDIR/$n/$name/sentinel"
    done
fi
# In the run without metrics, replace host one's directory before cleanup.
if [[ "$host" == 2 && "$REPLACE" == yes && ! -e "$TMPDIR/original" ]]; then
    run=("$TMPDIR"/1/argmin-multihost-raft-*)
    mv "${run[0]}" "$TMPDIR/original"
    mkdir "${run[0]}"
    echo replacement > "${run[0]}/sentinel"
fi
[[ "$command" != 'chronyc tracking' ]] || exit 0
exec bash -c "${command//"$TMPDIR/remote"/"$TMPDIR/$host"}"
''')
        ssh.chmod(0o700)
        (root / 'scp').symlink_to('/bin/false')
        launcher = Path(__file__).with_name('uat-multihost-raft')
        result = subprocess.run(
            [launcher, '--binary', '/bin/false', '--start-cluster',
             *(['--frontend-metrics'] if metrics else []),
             '--remote-root', root / 'remote', '--lifecycle-root', root / 'registry',
             '--hosts', '1,2,3', '--addresses', '10.0.0.1,10.0.0.2,10.0.0.3'],
            env=dict(os.environ, TMPDIR=root, LC_ALL="C", REPLACE="no" if metrics else "yes",
                     PATH=f"{root}:{os.environ['PATH']}"),
            text=True, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('File exists', result.stderr, result.stderr)
        if metrics:
            self.assertEqual(list((root / '1').iterdir()), [])
        else:
            replacement, = (root / '1').iterdir()
            self.assertEqual((replacement / 'sentinel').read_text(), 'replacement\n')
        for host in ('2', '3'):
            run, = (root / host).iterdir()
            self.assertEqual(stat.S_IMODE(run.stat().st_mode), 0o755)
            self.assertEqual((run / 'sentinel').read_text(), 'original\n')

    def test_shutdown_preserves_replacements_and_record_until_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / 'registry'
            registry.mkdir(mode=0o700)
            run_id = '20261230T120000Z-123-456'
            name = 'argmin-multihost-raft-' + run_id
            local = root / name
            hosts = ['one', 'two', 'three']
            remote = [root / host / name for host in hosts]
            identities = {path: prepare(path, exclusive=True) for path in [local, *remote]}
            for path in [local, *remote]:
                (path / 'sentinel').write_text('original')

            record = registry / (run_id + '.record')
            base = (f'run_id={run_id}\nhosts={",".join(hosts)}\nremote_root={root}/remote\n'
                    f'local_run={local}\nssh_config=\n')
            valid = (f'version=4\n{base}local_identity={identities[local]}\n'
                     f'remote_identities={",".join(identities[p] for p in remote)}\n')
            ssh = root / 'ssh'
            ssh.write_text(r'''#!/bin/bash
set -eu
host="${@: -2:1}"
command="${@: -1}"
if [[ "$host" == two && "$command" == *--remove-run* && -e "$TMPDIR/interrupt" ]]; then
    exit 255
fi
exec bash -c "${command//"$TMPDIR/remote"/"$TMPDIR/$host"}"
''')
            ssh.chmod(0o700)
            (root / 'systemctl').symlink_to('/bin/true')

            def shutdown():
                return subprocess.run(
                    [Path(__file__).with_name('uat-multihost-raft'), '--lifecycle-root', registry,
                     '--shutdown-cluster', run_id],
                    env=dict(HOME=tmp, TMPDIR=tmp, PATH=f"{tmp}:{os.environ['PATH']}"),
                    capture_output=True, text=True)

            for invalid in ['version=1\n' + base, valid.rsplit(',', 1)[0] + '\n']:
                record.write_text(invalid)
                record.chmod(0o600)
                self.assertNotEqual(shutdown().returncode, 0)
                self.assertEqual(record.read_text(), invalid)
            record.write_text(valid)
            for path in [local, remote[1]]:
                saved = path.rename(root / 'saved')
                path.mkdir()
                (path / 'sentinel').write_text('replacement')
                result = shutdown()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('retained', result.stderr)
                self.assertNotIn('cluster_shutdown_complete', result.stdout)
                self.assertEqual(record.read_text(), valid)
                for entry in [local, *remote]:
                    self.assertEqual((entry / 'sentinel').read_text(),
                                     'replacement' if entry == path else 'original')
                path.rename(path.parent / 'replacement')
                saved.rename(path)

            # Host one is gone when the SSH session to host two fails.
            interrupt = root / 'interrupt'
            interrupt.touch()
            result = shutdown()
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse(remote[0].exists())
            self.assertEqual(record.read_text(), valid)
            for path in [local, *remote[1:]]:
                self.assertEqual((path / 'sentinel').read_text(), 'original')
            interrupt.unlink()

            # A recreated path must still be verified during a retry.
            remote[0].mkdir(mode=0o700)
            sentinel = remote[0] / 'sentinel'
            sentinel.write_text('replacement')
            self.assertNotEqual(shutdown().returncode, 0)
            self.assertEqual(sentinel.read_text(), 'replacement')
            self.assertEqual(record.read_text(), valid)
            sentinel.unlink()
            remote[0].rmdir()
            result = shutdown()
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('cluster_shutdown_complete', result.stdout)
            for path in [local, *remote, record]:
                self.assertFalse(path.exists())

    def test_recreated_directory_with_reused_inode_checks_fractional_birth_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp) / 'run'
            prepare(run, exclusive=True)
            run.rmdir()
            replacement = prepare(run, exclusive=True)
            (run / 'sentinel').write_text('replacement')
            # Model reuse even on tmpfs. Only the last fractional digit
            # differs, so truncation to seconds or floats would lose it.
            stale = replacement[:-1] + ('1' if replacement.endswith('0') else '0')
            with self.assertRaisesRegex(ValueError, 'identity mismatch'):
                check_run(run, stale, missing_ok=True, remove=True)
            self.assertEqual((run / 'sentinel').read_text(), 'replacement')

    def test_unavailable_creation_time_blocks_removal(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp) / 'run'
            expected = prepare(run, exclusive=True)
            (run / 'sentinel').write_text('original')
            with patch('_workload_socket_dir.subprocess.run') as stat_command:
                for value in ('0.000000000', '0', '-', '1785257719'):
                    stat_command.return_value.stdout = value
                    with self.assertRaisesRegex(ValueError, 'creation time unavailable'):
                        check_run(run, expected, missing_ok=True, remove=True)
            self.assertEqual((run / 'sentinel').read_text(), 'original')
