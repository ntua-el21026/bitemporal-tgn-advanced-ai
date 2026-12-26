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
from . import budget, capsule, graph, transport


class Agent:
    def __init__(self, lane, development=False):
        self.root = private_dir(lane)
        self.secret = (self.root / "link.key").read_bytes()
        if not development:
            private_dir(self.root / "notice")
        self.version = budget.code()
        self.ns = "development" if development else "production"
        self.resident = None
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
        from ..operators import configure_cpu

        configure_cpu()
        self.runtime = digest(admission._current())
        self.allowed = os.sched_getaffinity(0)
        with host.shared(self.root):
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
            },
        )

    def run(self, g, job):
        t = g["task"]
        if t["exclusive"]:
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
        from ..worker import Worker

        with host.shared(job):
            j = Journal(job, self.ns)
            reused = self.resident is not None and self.resident.key == g["admission"]
            if not reused:
                self.resident = None
                self.resident = capsule.install(j, g["admission"], t["member"])
            w = Worker(read_design(), self.resident, j)
            u = w.units[t["unit"]]
            if u.family == "isolated":
                w.execute(u, t["groups"])
            else:
                limit = g.get("chunk")
                if limit and u.family not in ("catalog", "intervention"):
                    limit += len(list(j.folder(u).glob("*.group")))
                w.execute(u, limit=limit)
            return reused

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
        if (job / "started").exists() or (job / "fenced").exists():
            return False
        if self.ns == "production":
            require(time.time_ns() < g["decision_until"], "expired dispatch")
            private_dir(self.root / "notice")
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

        def pulse():
            beat = {"token": token, "at": time.time_ns()}
            transport.send(job / "beat", self.secret, beat)
            if self.ns == "production" and not t["exclusive"]:
                transport.send(self.root / "notice" / "beat", self.secret, beat)

        def renew():
            while not stop.wait(g["lease_ns"] / 3e9):
                if (job / "fenced").exists():
                    os.kill(os.getpid(), signal.SIGINT)
                    return
                pulse()

        pulse()
        error = None
        interruption = False
        reused = False
        heartbeat = None
        if not t["exclusive"]:
            heartbeat = threading.Thread(target=renew)
            heartbeat.start()
        # Untimed owners have no descendants. Exclusive slots have independent
        # process-group watchdogs and no heartbeat traffic inside a bracket.
        signal.setitimer(
            signal.ITIMER_REAL, max(1e-6, (g["stop"] - time.time_ns()) / 1e9)
        )
        closure = None
        try:
            reused = self.run(g, job)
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
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            stop.set()
            if heartbeat:
                heartbeat.join()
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
        transport.send(job / "receipt", self.secret, result)
        # Production uses a controller-local, lane-only notification return
        # path. The controller never probes the timing host during measurement.
        if self.ns == "production":
            transport.send(self.root / "notice" / token, self.secret, result)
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
