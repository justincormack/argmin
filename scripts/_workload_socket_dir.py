# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
"""Provision private UAT directories and verify ownership before cleanup."""

from contextlib import contextmanager
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys


FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


@contextmanager
def parent_fd(path, *, create=False):
    path = path.absolute()
    if '..' in path.parts or not path.name:
        raise ValueError("invalid directory path")
    parent = os.open('/', FLAGS)
    try:
        for name in path.parts[1:-1]:
            if create:
                try:
                    os.mkdir(name, 0o700, dir_fd=parent)
                except FileExistsError:
                    pass
            child = os.open(name, FLAGS, dir_fd=parent)
            os.close(parent)
            parent = child
            info = os.fstat(parent)
            if (info.st_uid not in (0, os.geteuid())
                    or (info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX)):
                raise ValueError("unsafe directory ancestor")
        yield parent
    finally:
        os.close(parent)


def private_directory(fd):
    info = os.fstat(fd)
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("directory must be owned by the service user with mode 0700")
    return info


def identity(fd):
    info = private_directory(fd)
    # Linux os.fstat lacks birth time. Ask GNU stat about this same open
    # directory, retaining all nine fractional digits without a float.
    birth = subprocess.run(
        ['stat', '-L', '--printf=%.9W', f'/proc/self/fd/{fd}'],
        pass_fds=(fd,), env=dict(os.environ, LC_ALL='C'), check=True,
        text=True, stdout=subprocess.PIPE).stdout
    if not re.fullmatch(r'[1-9][0-9]*[.][0-9]{9}', birth):
        raise ValueError("run directory creation time unavailable")
    return f"{info.st_dev}:{info.st_ino}:{birth}"


def prepare(path, *, exclusive=False):
    with parent_fd(path, create=True) as parent:
        try:
            os.mkdir(path.name, 0o700, dir_fd=parent)
        except FileExistsError:
            if exclusive:
                raise
        fd = os.open(path.name, FLAGS, dir_fd=parent)
        try:
            if exclusive:
                return identity(fd)
            private_directory(fd)
        finally:
            os.close(fd)


def check_run(path, expected, *, missing_ok=False, remove=False):
    with parent_fd(path) as parent:
        try:
            fd = os.open(path.name, FLAGS, dir_fd=parent)
        except FileNotFoundError:
            # Only absence of the final component is an idempotent success.
            if missing_ok:
                return
            raise
        try:
            if identity(fd) != expected:
                raise ValueError("run directory identity mismatch")
            if remove:
                # Delete children through the verified descriptor. Creation
                # time stays stable across interruptions and retries.
                for name in os.listdir(fd):
                    if stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                        shutil.rmtree(name, dir_fd=fd)
                    else:
                        os.unlink(name, dir_fd=fd)
                current = os.stat(path.name, dir_fd=parent, follow_symlinks=False)
                if not os.path.samestat(os.fstat(fd), current):
                    raise ValueError("run directory changed during cleanup")
                os.rmdir(path.name, dir_fd=parent)
        finally:
            os.close(fd)


if __name__ == '__main__':
    try:
        if sys.argv[1] == '--create-run':
            if sys.version_info < (3, 11) or not shutil.rmtree.avoids_symlink_attacks:
                raise ValueError("multihost cleanup requires Python 3.11+ with fd-based rmtree")
            print(prepare(Path(sys.argv[2]), exclusive=True))
        elif sys.argv[1] in ('--check-run', '--remove-run', '--require-run'):
            check_run(Path(sys.argv[2]), sys.argv[3], missing_ok=sys.argv[1] != '--require-run',
                      remove=sys.argv[1] == '--remove-run')
        else:
            prepare(Path(sys.argv[1]))
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        action = sys.argv[1] if sys.argv[1].startswith('--') else 'prepare private socket directory'
        sys.exit(f"Cannot {action}: {error}")
