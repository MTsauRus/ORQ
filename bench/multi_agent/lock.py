"""Namespace lock: one start/stop/run at a time per namespace, created with O_EXCL.

A lock left by a crashed process is reported with its pid; `unlock` removes it only when that
pid is no longer alive. The lock is not a security boundary, just a guard against two operators
or two terminals driving the same namespace.
"""
from __future__ import annotations

import datetime as dt
import json
import os
import socket
import sys

from .errors import ToolError


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform == 'win32':
        import ctypes
        kernel = ctypes.windll.kernel32
        process_query_limited_information = 0x1000
        handle = kernel.OpenProcess(process_query_limited_information, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == 259  # STILL_ACTIVE
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def read_lock(path) -> dict | None:
    try:
        return json.loads(open(path, encoding='utf-8').read())
    except (OSError, ValueError):
        return None


class NamespaceLock:
    def __init__(self, path, command: str):
        self.path = path
        self.command = command
        self.info = None

    def __enter__(self):
        info = {'pid': os.getpid(), 'host': socket.gethostname(), 'command': self.command,
                'createdAt': dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}
        try:
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError:
            held = read_lock(self.path) or {}
            stale = not pid_alive(int(held.get('pid', 0) or 0)) if held else True
            raise ToolError('LOCK_HELD', f'namespace is locked by {held or "an unreadable lock file"}; '
                            + ('the holder is not running: `unlock` removes it' if stale
                               else 'wait for it to finish'), lock=held, stale=stale) from None
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(info, f)
        self.info = info
        return self

    def __exit__(self, *exc):
        try:
            os.remove(self.path)
        except FileNotFoundError:
            pass
        return False


def unlock(path) -> dict:
    held = read_lock(path)
    if held is None:
        if os.path.exists(path):
            os.remove(path)
            return {'removed': True, 'lock': None}
        return {'removed': False, 'lock': None}
    if pid_alive(int(held.get('pid', 0) or 0)):
        raise ToolError('LOCK_ACTIVE', f'lock holder pid {held["pid"]} is still running', lock=held)
    os.remove(path)
    return {'removed': True, 'lock': held}
