"""Linux wall deadlines. The supervising process does no study I/O while waiting."""

import json
import os
import select
import signal
import traceback
from contextlib import contextmanager
from contextvars import ContextVar
from tempfile import TemporaryFile
from time import time_ns

from ..design import require

_boundary = ContextVar("write_cutoff", default=None)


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


def guarded(fn, stop, close):
    """Run a synchronous CLI operation and its inheriting children in one session.

    PID file descriptors prevent recycled PID signalling. A blocked kernel call
    may outlive SIGKILL. Such a mount must remain fenced until independently clear.
    """
    require(time_ns() < stop < close, "no guarded work window")
    with TemporaryFile() as result:
        pid = os.fork()
        if pid == 0:
            try:
                os.setsid()
                with writes_before(stop):
                    value = fn()
                result.write(json.dumps(value, allow_nan=False).encode())
                result.flush()
                os._exit(0)
            except BaseException:  # noqa: BLE001 - a forked child must exit here
                traceback.print_exc()
                os._exit(1)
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

                halt(signal.SIGTERM)
                exited(stop + (close - stop) // 2)
                halt(signal.SIGKILL)
                if exited(close):
                    os.waitpid(pid, 0)
                raise TimeoutError(
                    "deadline reached, fence the assignment and reconcile partial evidence"
                )
            _, status = os.waitpid(pid, 0)
            if status:
                raise RuntimeError(
                    "guarded operation failed, inspect retained progress"
                )
            result.seek(0)
            return json.load(result)
        finally:
            os.close(fd)


def preparation(root):
    """Read the independent, nonrenewable preparation authority bound to the clock."""
    from ..campaign import require_clock
    from ..lineage import digest
    from . import budget

    clock = require_clock(root)
    permit = budget.approved(root / "fleet", "activation")
    require(
        digest(permit) == clock["activation"] and permit["code"] == budget.code(),
        "preparation binding",
    )
    end = min(budget.COURSE_END, clock["deadline_ns"], permit["prepare_until_ns"])
    stop = end - permit["close_ns"]
    require(time_ns() < stop, "preparation expired")
    return stop, end
