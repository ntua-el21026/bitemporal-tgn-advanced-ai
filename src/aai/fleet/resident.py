"""Bounded isolated siblings on one owner, with distinct grants and receipts."""

import hmac
import sys
from contextlib import contextmanager
from hashlib import sha256
from time import monotonic_ns

from .. import acquire
from ..design import require
from ..lineage import digest
from ..worker import Worker
from .bridge import BridgeWorker


class Package:
    """A rolling package. Each ID must first obtain its own live authorization."""

    def __init__(self, scope, parent):
        self.scope = scope
        self.parent = parent
        self.ids = {}
        self.series = {}
        self.proofs = {}
        self.seal = None

    @classmethod
    def next(cls, previous, grant):
        width = grant.get("resident_width", 1)
        if width == 1:
            return None
        task = grant["task"]
        require(
            type(width) is int
            and width in (2, 4)
            and task["family"] == "isolated"
            and grant["standing"] == grant["decision"],
            "unapproved resident work",
        )
        # The registered profile contains the cut in the original calendar.
        # Neither the parent nor its preceding/following group may change.
        (parent,) = task["parents"]
        scope = digest(
            [
                grant["standing"],
                grant["lane"],
                grant["boot"],
                grant["runtime"],
                grant.get("launch"),
                grant["admission"],
                task["unit"],
                parent,
                task["profile"],
                width,
            ]
        )
        if (
            not previous
            or previous.scope != scope
            or len(previous.ids) >= width
            or task["key"] in previous.ids
        ):
            previous = cls(scope, parent)
        require(
            not any(
                set(task["groups"]).intersection(groups)
                for _, groups in previous.ids.values()
            ),
            "overlapping resident positions",
        )
        previous.ids[task["key"]] = grant["generation"], tuple(task["groups"])
        return previous

    def authenticate(self, worker):
        """Check the complete ancestor closure against this job's independent mailbox."""
        journal = worker.journal
        evidence = []
        for key, series in self.series.items():
            unit = worker.units[key]
            require(
                set(journal.folder(unit).glob("*.group"))
                == {journal.path(unit, g) for g in series.pins},
                "changed resident group set",
            )
            for group, pin in series.pins.items():
                data = journal.path(unit, group).read_bytes()
                body = memoryview(data)[32:]
                require(
                    hmac.compare_digest(journal.sign(body), data[:32])
                    and sha256(body).hexdigest() == pin,
                    "changed resident ancestor",
                )
            evidence.append(
                [series.seal, digest(series.boundaries), journal.attempts(unit)]
            )
        return digest(
            [worker.version, worker.case.key, self.scope, self.proofs, evidence]
        )


class _Owner:
    """Cache only independently reopened ancestors. Child execution is unchanged."""

    def read(self, u, cache=None, partial=False):
        package = self.package
        if u.key != package.parent or partial:
            return super().read(u, cache, partial)
        if package.seal is None:
            result = super().read(u, package.series)
            package.proofs = getattr(self, "proofs", {}).copy()
            package.seal = package.authenticate(self)
        else:
            require(
                package.authenticate(self) == package.seal, "changed ancestor proof"
            )
            if package.proofs:
                require(
                    all(
                        self.transition["bridge"]["records"][k] == proof
                        for k, proof in package.proofs.items()
                    ),
                    "changed bridge qualification",
                )
                self.proofs.update(package.proofs)
            result = package.series[u.key]
        if cache is not None:
            cache.update(package.series)
        return result


class Resident(_Owner, Worker):
    pass


class ResidentBridge(_Owner, BridgeWorker):
    pass


@contextmanager
def service(record):
    """Observe exclusive elapsed times without replacing numerical callables."""
    monitor = sys.monitoring
    tool = next((i for i in (3, 4) if monitor.get_tool(i) is None), None)
    if tool is None:
        record["available"] = False
        yield
        return
    labels = {
        _Owner.read.__code__: "package",
        Worker.read.__code__: "ancestor",
        BridgeWorker.read.__code__: "ancestor",
        Worker._open.__code__: "continuation",
        BridgeWorker._open.__code__: "continuation",
        acquire.check_successor.__code__: "successor",
        acquire.request.__code__: "request",
    }
    stack = []

    def start(code, offset):
        stack.append([code, monotonic_ns(), 0])

    def stop(code, offset, result):
        now = monotonic_ns()
        if not stack or stack[-1][0] != code:
            record["complete"] = False
            return
        _, at, nested = stack.pop()
        if stack:
            stack[-1][2] += now - at
        key = labels[code]
        record[key + "_ns"] = record.get(key + "_ns", 0) + now - at - nested
        record[key + "_calls"] = record.get(key + "_calls", 0) + 1

    events = monitor.events
    monitor.use_tool_id(tool, "N03 service intervals")
    record.update(available=True, complete=False)
    try:
        monitor.register_callback(tool, events.PY_START, start)
        monitor.register_callback(tool, events.PY_RETURN, stop)
        for code in labels:
            monitor.set_local_events(tool, code, events.PY_START | events.PY_RETURN)
        yield
        record["complete"] = not stack
    finally:
        for code in labels:
            monitor.set_local_events(tool, code, 0)
        monitor.register_callback(tool, events.PY_START, None)
        monitor.register_callback(tool, events.PY_RETURN, None)
        monitor.free_tool_id(tool)
