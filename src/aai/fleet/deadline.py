"""Linux wall deadlines. The supervising process does no study I/O while waiting."""

import json
import os
import select
import signal
import socket
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from tempfile import TemporaryFile
from time import time_ns

from ..design import require

_boundary = ContextVar("write_cutoff", default=None)
_sessions = ContextVar("worker_sessions", default=None)


def supervise_session(pid, cutoff):
    """Register a fresh session before its launcher sends the first request."""
    channel = _sessions.get()
    if channel is None:
        return
    require(cutoff <= _boundary.get() and os.getpgid(pid) == pid, "unguarded session")
    fd = os.pidfd_open(pid)
    try:
        socket.send_fds(channel, [str(pid).encode("ascii")], [fd])
    finally:
        os.close(fd)


def _stop_sessions(channel):
    """No monitoring traffic during measurement. Ignore already exited leaders."""
    channel.setblocking(False)
    while True:
        try:
            raw, fds, _, _ = socket.recv_fds(channel, 32, 1)
        except BlockingIOError:
            return
        if not raw:
            return
        for fd in fds:
            try:
                if not select.select([fd], [], [], 0)[0]:
                    os.killpg(int(raw), signal.SIGKILL)
            except ProcessLookupError:
                pass
            finally:
                os.close(fd)


def check_session_guard(cutoff):
    require(
        _sessions.get() is not None and _boundary.get() == cutoff,
        "missing external supervisor",
    )
    check_write()


def check_write():
    end = _boundary.get()
    if end is not None and time_ns() >= end:
        raise TimeoutError("write outside reservation")


@contextmanager
def writes_before(limit):
    old = _boundary.get()
    token = _boundary.set(limit if old is None else min(limit, old))
    try:
        check_write()
        yield
        check_write()
    finally:
        _boundary.reset(token)


def guarded(fn, stop, close, *, sessions=False):
    """Run a synchronous CLI operation and its inheriting children in one session.

    PID file descriptors prevent recycled PID signalling. A blocked kernel call
    may outlive SIGKILL. Such a mount must remain fenced until independently clear.
    """
    require(time_ns() < stop < close, "no guarded work window")
    from contextlib import ExitStack

    with TemporaryFile() as result, ExitStack() as stack:
        if sessions:
            receiver, sender = socket.socketpair(type=socket.SOCK_DGRAM)
            stack.enter_context(receiver)
            stack.enter_context(sender)
        pid = os.fork()
        if pid == 0:
            try:
                os.setsid()
                if sessions:
                    receiver.close()
                    _sessions.set(sender)
                with writes_before(stop):
                    value = fn()
                result.write(json.dumps(value, allow_nan=False).encode())
                result.flush()
                os._exit(0)
            except BaseException:  # noqa: BLE001 - a forked child must exit here
                traceback.print_exc()
                os._exit(1)
        if sessions:
            sender.close()
        fd = os.pidfd_open(pid)
        try:

            def exited(until):
                return bool(
                    select.select([fd], [], [], max(0, (until - time_ns()) / 1e9))[0]
                )

            if not exited(stop) or time_ns() >= stop:
                # The child has not been reaped. Its process group cannot be reused.
                def halt(sig):
                    try:
                        os.killpg(pid, sig)
                    except ProcessLookupError:
                        signal.pidfd_send_signal(fd, sig)

                if sessions:
                    _stop_sessions(receiver)
                halt(signal.SIGTERM)
                exited(stop + (close - stop) // 2)
                halt(signal.SIGKILL)
                if sessions:
                    _stop_sessions(receiver)
                if exited(close):
                    os.waitpid(pid, 0)
                raise TimeoutError(
                    "deadline reached, fence the assignment and reconcile partial evidence"
                )
            _, status = os.waitpid(pid, 0)
            if status:
                if sessions:
                    _stop_sessions(receiver)
                raise RuntimeError(
                    "guarded operation failed, inspect retained progress"
                )
            result.seek(0)
            return json.load(result)
        finally:
            os.close(fd)


def preparation(root, *, staging=False):
    """Read the independent, nonrenewable preparation authority bound to the clock."""
    from ..campaign import require_clock
    from ..lineage import digest
    from . import budget, extension

    clock = require_clock(root)
    permit = budget.approved(root / "fleet", "activation")
    require(
        digest(permit) == clock["activation"]
        and extension.binding(root / "fleet", permit)["code"] == budget.code(),
        "preparation binding",
    )
    return preparation_window(clock, permit, staging=staging)


def preparation_window(clock, permit, *, staging):
    from ..campaign import limit
    from . import authority

    end = min(limit(clock), permit["prepare_until_ns"])
    if staging and clock.get("profile") == authority.PROFILE:
        custody = permit["hosts"][authority.role(permit, "custody")]
        end = min(end, permit["hard_ns"], custody["until_ns"])
        require(time_ns() + permit["close_ns"] < end, "archive access expired")
    stop = end - permit["close_ns"]
    require(time_ns() < stop, "preparation expired")
    return stop, end
