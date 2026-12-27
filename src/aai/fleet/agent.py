"""One resident CPU owner. Distinct signed assignments can share an immutable member."""

import fcntl
import os
import resource
import signal
import threading
import time

from .. import admission
from ..design import read_design, require
from ..journal import Journal, atomic, private_dir
from ..lineage import digest, fields
from ..recovery import acceptance, commands, host
from ..recovery.store import Store
from . import (
    authority,
    budget,
    capsule,
    graph,
    numerics,
    preparation,
    storage,
    transport,
)
from .deadline import writes_before


def _approval(job, g, clock):
    """Check the exact assignment before opening any member on a single-operator lane."""
    from ..lineage import pins

    if "standing" in g:
        from . import standing

        return standing.worker(job, g, clock)
    pin = g["decision"]
    pins(pin)
    doc = budget.approved(job / "fleet", "decisions/" + pin)
    fields(
        doc,
        namespace="production",
        purpose="wave",
        code=g["code"],
        sequence=g["sequence"],
        expires_ns=g["decision_until"],
        cut_id=g["cut_id"],
        profile=authority.PROFILE,
    )
    fields(doc["scope"], clock=clock)
    fields(doc["wave"][g["lane"]], key=g["task"]["key"], stop=g["stop"])
    slot = doc["slots"][g["lane"]]
    fields(
        slot, boot=g["boot"], cpu=g["cpu"], runtime=g["runtime"], lease_ns=g["lease_ns"]
    )
    member = g["task"]["member"]
    if g["task"]["exclusive"]:
        require(slot["releases"][member] == g["release"], "different timing release")
    else:
        require(
            doc["admissions"][member] == g["admission"],
            "different diagnostic admission",
        )
    budget._recompute(pin, budget.encode_json(doc), "production")
    budget.fresh(doc, time.time_ns(), g["cut_id"])


class Agent:
    def __init__(self, lane, development=False):
        self.root = private_dir(lane)
        self.secret = (self.root / "link.key").read_bytes()
        if not development:
            private_dir(self.root / "notice")
        self.version = budget.code()
        self.ns = "development" if development else "production"
        self.resident = None
        self.package = None
        self.last = None
        self.lock = (self.root / "owner.lock").open("a")
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(
            all(
                os.environ.get(k) == v
                for k, v in host._ENV.items()
                if k.endswith("THREADS") or k == "CUDA_VISIBLE_DEVICES"
            ),
            "single-thread CPU environment",
        )
        self.launch = None if development else numerics.startup(self.root, self.version)
        self.worker_phase = None
        from ..operators import configure_cpu

        configure_cpu()
        self.runtime = digest(admission._current())
        if self.launch:
            fields(self.launch[1], runtime=self.runtime)
        self.allowed = os.sched_getaffinity(0)
        with host.shared(self.root):
            self.allocation = storage.sample(self.root, lane=True)
            self.online()

    def online(self):
        transport.send(
            self.root / "online",
            self.secret,
            {
                "at": time.time_ns(),
                "boot": host._boot(),
                "code": self.version,
                "runtime": self.runtime,
                **({"launch": self.launch[0]} if self.launch else {}),
                "allocation": self.allocation,
                "free": storage.available(self.root),
            },
        )

    def run(self, g, job):
        t = g["task"]
        if t["exclusive"]:
            self.package = None
            self.resident = None
            store = Store(job, self.ns)
            commands.execute(
                store,
                t["key"],
                release=g["release"],
                decision=g["decision"],
                assignment=acceptance.assignment(g),
            )
            return False
        from contextlib import nullcontext

        from .continuation import reader
        from .resident import Package, service

        setup = time.monotonic_ns()
        with (
            host.shared(job),
            preparation.worker_guard(getattr(self, "worker_phase", None)),
        ):
            j = Journal(job, self.ns)
            reused = self.resident is not None and self.resident.key == g["admission"]
            if not reused:
                self.resident = None
                self.resident = capsule.install(j, g["admission"], t["member"])
            self.package = Package.next(self.package if reused else None, g)
            w = reader(job, read_design(), self.resident, j, package=self.package)
            if getattr(w, "original", None):
                # The candidate owns a distinct S0 even if every ancestor
                # was previously closed by the original implementation.
                j.seed(self.resident, create=True)
            u = w.units[t["unit"]]
            if "standing" in g:
                self.service["setup_ns"] = time.monotonic_ns() - setup
            with service(self.service) if "standing" in g else nullcontext():
                if u.family == "isolated":
                    if self.package:
                        self.service.update(
                            package=digest(self.package.ids),
                            width=len(self.package.ids),
                            reused_ancestors=self.package.seal is not None,
                        )
                    w.execute(u, t["groups"])
                else:
                    limit = g.get("chunk")
                    if limit and u.family not in ("catalog", "intervention"):
                        present = set(j.folder(u).glob("*.group"))
                        if "accepted_prefix" in g:
                            expected = t["groups"][: g["accepted_prefix"]]
                            require(
                                present == {j.path(u, i) for i in expected},
                                "assignment prefix differs from installed groups",
                            )
                        limit += len(present)
                    w.execute(u, limit=limit)
            return reused

    def _notify(self, grant, job):
        """The immutable receipt is the outbox. Retry notice delivery only."""
        token = grant["token"]
        if self.ns == "development" and not (self.root / "notice").exists():
            return
        result = transport.receive(job / "receipt", self.secret)
        fields(result, token=token, grant=digest(grant), generation=grant["generation"])
        cutoff = transport.deadline(grant)
        delay = 0.1
        while time.time_ns() < cutoff:
            try:
                with (
                    writes_before(cutoff),
                    transport.mounted(self.root / "notice", self.ns) as root,
                ):
                    path = root / token
                    if path.exists():
                        require(
                            transport.receive(path, self.secret) == result,
                            "conflicting notice",
                        )
                        transport.sync_directory(root)
                    else:
                        transport.send(path, self.secret, result, new=True)
                return
            except OSError:
                # The controller also collects directly after the reservation.
                time.sleep(min(delay, max(0, (cutoff - time.time_ns()) / 1e9)))
                delay = min(5, 2 * delay)

    def _deliver(self, grant, job, result=None):
        """Bound notification even if the return filesystem stops responding."""
        cutoff = transport.deadline(grant)
        if time.time_ns() >= cutoff:
            return
        signal.setitimer(signal.ITIMER_REAL, max(1e-6, (cutoff - time.time_ns()) / 1e9))
        try:
            if result is not None:
                with writes_before(cutoff):
                    transport.send(job / "receipt", self.secret, result, new=True)
            if grant.get("physical"):
                self.online()
            self._notify(grant, job)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)

    def once(self):
        path = self.root / "grant"
        if not path.exists():
            return False
        g = transport.receive(path, self.secret)
        token = g["token"]
        if token == self.last:
            return False
        self.last = token
        job = transport.secure(self.root / "jobs" / token, self.root)
        fields(g, namespace=self.ns, code=self.version)
        if (job / "receipt").exists():
            self._deliver(g, job)
            return False
        if (job / "started").exists() or (job / "fenced").exists():
            return False
        if self.ns == "production":
            require(time.time_ns() < g["decision_until"], "expired dispatch")
            private_dir(self.root / "notice")
            clock = authority.recorded(self.root)
            if "profile" in clock:
                self.worker_phase = _approval(job, g, clock)
            numerics.grant(self.launch, g)
        fields(
            g,
            namespace=self.ns,
            boot=host._boot(),
            code=self.version,
            runtime=self.runtime,
        )
        t = g["task"]
        issued = graph.compile_plan(self.ns == "development")[t["key"]]
        fields(t, **{k: v for k, v in issued.items() if k != "groups"})
        require(
            (
                t["groups"] == issued["groups"]
                or t["family"] == "isolated"
                and set(t["groups"]) <= set(issued["groups"])
            )
            and g["cpu"] in self.allowed
            and time.time_ns() < g["stop"],
            "scope or deadline",
        )
        os.sched_setaffinity(0, {g["cpu"]})
        atomic(job / "started", str(time.time_ns()).encode(), new=True)
        started = time.monotonic_ns()
        stop = threading.Event()

        def renew(beat):
            while not stop.wait(g["lease_ns"] / 3e9):
                try:
                    at = time.time_ns()
                    if (job / "fenced").exists() or at > min(
                        g["stop"], beat["at"] + g["lease_ns"]
                    ):
                        raise InterruptedError("lost renewal")
                    beat = transport.pulse(job, self.secret, g, at, beat)
                except (ValueError, OSError):
                    os.kill(os.getpid(), signal.SIGINT)
                    return

        error = None
        interruption = False
        reused = False
        heartbeat = None
        if not t["exclusive"]:
            first = transport.pulse(job, self.secret, g, time.time_ns())
            heartbeat = threading.Thread(target=renew, args=(first,))
            heartbeat.start()
        # Untimed owners have no descendants. Exclusive slots have independent
        # process-group watchdogs and no heartbeat traffic inside a bracket.
        signal.setitimer(
            signal.ITIMER_REAL, max(1e-6, (g["stop"] - time.time_ns()) / 1e9)
        )
        closure = None
        self.service = {}
        try:
            with writes_before(g["stop"]):
                reused = self.run(g, job)
                if g.get("physical"):
                    frozen = transport.hot_output(job, g)
            if t["exclusive"]:
                store = Store(job, self.ns)
                index = len(commands._locations(store, t["key"])) - 1
                closure = acceptance.closure(store, t["key"], index)
        except (
            KeyboardInterrupt,
            OSError,
            RuntimeError,
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            MemoryError,
            OverflowError,
        ) as exc:
            error = f"{type(exc).__name__} {exc}"
            interruption = isinstance(exc, (KeyboardInterrupt, InterruptedError))
            self.resident = None
            self.package = None
        finally:
            stop.set()
            try:
                if heartbeat:
                    heartbeat.join()
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
        result = {
            "token": token,
            "grant": digest(g),
            "generation": g["generation"],
            "at": time.time_ns(),
            "error": error,
            "closure": closure,
            "interruption": interruption,
            "reused": reused,
            "elapsed_ns": time.monotonic_ns() - started,
            "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        }
        if self.launch:
            result["launch"] = self.launch[0]
        if self.service:
            result["service"] = self.service
        if g.get("physical"):
            self.allocation = storage.sample(self.root, lane=True)
            result.update(
                allocation=self.allocation, frozen=frozen if not error else {}
            )
        self._deliver(g, job, result)
        return True

    def serve(self):
        from contextlib import closing

        from .events import Changes

        with closing(Changes()) as events:
            events.watch([self.root])
            self._listen(events)

    def _listen(self, events):
        while True:
            with host.shared(self.root, wait=True):
                if (self.root / "stop").exists():
                    return
                if time.time() - (self.root / "online").stat().st_mtime > 1:
                    self.online()
                path = self.root / "grant"
                ready = (
                    path.exists()
                    and transport.receive(path, self.secret)["token"] != self.last
                )
            if ready:
                self.once()
            else:
                events.wait(0.5)
