"""Development-only receipt readback. The controller remains the sole writer."""

import ctypes
import json
import multiprocessing
import os
import resource
import signal
import stat
import struct
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from pathlib import Path
from time import monotonic_ns, time_ns

from ..design import read_design, require
from ..journal import Journal
from ..lineage import digest
from ..recovery.host import _ENV
from . import transport


def _core(cpu):
    folder = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
    return tuple(
        int((folder / f).read_text()) for f in ("physical_package_id", "core_id")
    )


def _initialize(cpu, memory_bytes, temporary_bytes, root, member):
    global _reader
    os.sched_setaffinity(0, {cpu})
    resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    # Torch creates an import-time helper. Remove its whole scratch directory
    # before accepting any return or switching permanently to read-only mode.
    resource.setrlimit(resource.RLIMIT_FSIZE, (temporary_bytes, temporary_bytes))
    with tempfile.TemporaryDirectory() as startup:
        tempfile.tempdir = startup
        from ..admission import generated
        from ..operators import configure_cpu
        from ..worker import Worker

        configure_cpu()
        dataset, model, seed = member.split("/")
        case = generated(model, dataset, int(seed))
        _reader = Worker(read_design(), case, Journal(root, "development"))
        tempfile.tempdir = None
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    # Linux Landlock ABI 3+ covers truncate as well as file creation and writes.
    # No controller connection or writable job handles survive spawn.
    require(os.uname().machine in ("x86_64", "aarch64"), "unsupported verifier ABI")
    libc = ctypes.CDLL(None, use_errno=True)
    read = (1 << 2) | (1 << 3)
    mask = ctypes.c_uint64((1 << 15) - 1)
    fd = libc.syscall(444, ctypes.byref(mask), ctypes.sizeof(mask), 0)
    require(fd >= 0, "verifier requires Landlock ABI 3")
    try:
        # Keep the control database, mailbox credentials and policy keys
        # outside the permitted read tree. Only Python, source and N03 data
        # are needed after initialization.
        for path in (
            sys.prefix,
            sys.base_prefix,
            Path(__file__).parents[1],
            _reader.journal.base,
        ):
            directory = os.open(path, os.O_PATH | os.O_DIRECTORY)
            try:
                rule = struct.pack("=Qi", read, directory)
                require(libc.syscall(445, fd, 1, rule, 0) == 0, "verifier read scope")
            finally:
                os.close(directory)
        require(
            libc.prctl(38, 1, 0, 0, 0) == 0 and libc.syscall(446, fd, 0) == 0,
            "read-only verifier restriction failed",
        )
    finally:
        os.close(fd)


def _identity():
    return os.getpid(), tuple(os.sched_getaffinity(0)), _reader.case.key


def _stat(journal, path):
    try:
        s = transport.secure(path, journal.base).lstat()
    except FileNotFoundError:
        return None
    require(stat.S_ISREG(s.st_mode), "non-file in readback")
    return (s.st_dev, s.st_ino, s.st_mtime_ns, s.st_ctime_ns, s.st_size)


def _units(units, task):
    seen = set()
    order = [task["unit"]]
    for key in order:
        if key not in seen:
            seen.add(key)
            unit = units[key]
            order.extend(unit.parents)
            yield unit


def _snapshot(owner, grant):
    """Pin local inodes around authenticated readback, including missing groups."""
    journal = owner.journal
    task = grant["task"]
    paths = [
        journal.base / "authority.key",
        journal.base / "immutable" / grant["admission"],
    ]
    for unit in _units(owner.units, task):
        paths.append(journal.folder(unit) / "attempts.jsonl")
        if unit.family == "isolated":
            paths.extend(journal.path(unit, i) for i in task["groups"])
        else:
            paths.extend(sorted(journal.folder(unit).glob("*.group")))
    pins = [(str(p.relative_to(journal.base)), _stat(journal, p)) for p in paths]
    return digest(pins), sum(s[-1] for _, s in pins if s)


def _verify(grant, rejected, snapshot, parents):
    start = monotonic_ns()
    # Default SIGALRM also bounds a child stuck in native readback. A lost
    # reader never makes a decision on behalf of the controller.
    deadline = transport.deadline(grant)
    if deadline <= time_ns():
        return None
    signal.setitimer(signal.ITIMER_REAL, max(1e-6, (deadline - time_ns()) / 1e9))
    try:
        require(_reader.case.key == grant["admission"], "unrelated admission")
        if _snapshot(_reader, grant) != snapshot:
            return None
        try:
            _, output, failed = transport.verify_diagnostic(
                _reader, grant["task"], rejected, expected=parents
            )
            error = None
        except (ValueError, KeyError, TypeError, IndexError, RuntimeError) as exc:
            output, failed, error = None, None, f"{type(exc).__name__} {exc}"
        if _snapshot(_reader, grant) != snapshot:
            return None
        return (
            output,
            failed,
            error,
            {
                "pid": os.getpid(),
                "elapsed_ns": monotonic_ns() - start,
                "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            },
        )
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


@dataclass
class _Pending:
    cpu: int
    future: object
    authority: tuple
    snapshot: tuple
    size: int
    capture_ns: int


class VerificationPool:
    """One outstanding return per isolated core, with no overflow queue.

    A restart needs only the captured receipt and the existing mailbox. Reader
    state is disposable. Oversize jobs stay on the original serial path.
    """

    def __init__(
        self, controller, *, cores, retained_bytes, temporary_bytes, memory_bytes
    ):
        require(controller.dev and controller.ns == "development", "development only")
        require(
            all(os.environ.get(k) == v for k, v in _ENV.items()), "verifier environment"
        )
        self.allowed = os.sched_getaffinity(0)
        physical = {_core(cpu) for cpu in cores}
        self.writer = {cpu for cpu in self.allowed if _core(cpu) not in physical}
        require(
            cores
            and set(cores) <= self.allowed
            and self.writer
            and len(physical) == len(cores),
            "verifier core isolation",
        )
        require(
            all(
                type(n) is int and n > 0
                for n in (memory_bytes, retained_bytes, temporary_bytes)
            ),
            "verifier limits",
        )
        self.c = controller
        self.cores = cores
        self.memory = memory_bytes
        self.retained = retained_bytes
        self.temporary = temporary_bytes
        self.pending = {}
        self.readers = {}

    def __enter__(self):
        require(
            getattr(self.c, "verification", None) is None, "duplicate verification pool"
        )
        (member,) = {t["member"] for t in self.c.graph.values() if not t["exclusive"]}
        try:
            futures = {}
            for cpu in self.cores:
                executor = self.readers[cpu] = ProcessPoolExecutor(
                    max_workers=1,
                    mp_context=multiprocessing.get_context("spawn"),
                    initializer=_initialize,
                    initargs=(
                        cpu,
                        self.memory,
                        self.temporary // len(self.cores),
                        self.c.root,
                        member,
                    ),
                )
                futures[cpu] = executor.submit(_identity)
            os.sched_setaffinity(0, self.writer)
            for cpu, f in futures.items():
                _, cpus, self.admission = f.result(timeout=90)
                require(cpus == (cpu,), "verifier affinity")
            self.c.verification = self
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *exc):
        self.c.verification = None
        os.sched_setaffinity(0, self.allowed)
        for executor in self.readers.values():
            executor.shutdown(wait=True, cancel_futures=True)
        self.pending.clear()

    def discard_inactive(self):
        for token, job in list(self.pending.items()):
            if (
                job.future.done()
                and not self.c.db.execute(
                    "select 1 from attempts where token=? and ended is null", (token,)
                ).fetchone()
            ):
                del self.pending[token]

    def _authority(self, row, grant):
        from .controller import _placement

        c = self.c
        c.configure()
        current = c._active(row)
        live = c.row()
        lane = c.slots[grant["lane"]]
        if (
            current is None
            or current["status"] != "publishing"
            or live["mode"] not in ("running", "drain")
            or live["namespace"] != "development"
            or live["code"] != c.version
            or grant["code"] != c.version
            or grant["admission"] != self.admission
            or grant["placement"] != _placement(lane)
            or grant["task"]["key"] != row["id"]
            or any(
                current[k] != row[k]
                for k in ("receipt", "grant", "generation", "expires", "beat")
            )
        ):
            return None
        parents = []
        for u in _units(c.units, grant["task"]):
            if u.key != grant["task"]["unit"]:
                parent = c.db.execute(
                    """select t.id,t.generation,a.token,a.output from tasks t join attempts a
                       using(id,generation) where t.id=? and t.state='accepted'
                       and a.status='accepted' and a.ended is not null""",
                    (u.key,),
                ).fetchone()
                if not parent:
                    return None
                parents.append(tuple(parent))
        return (tuple(current), tuple(parents), digest(lane), live["start"])

    def diagnostic(self, row, grant, job):
        """Collect a finished check, defer pending work, or run oversize work inline."""
        token = row["token"]
        if token in self.pending:
            return self._poll(token)
        start = monotonic_ns()
        free = self.readers.keys() - {p.cpu for p in self.pending.values()}
        if not free and self.readers:
            return None
        authority = self._authority(row, grant)
        if authority is None:
            return None
        c = self.c
        t = grant["task"]
        unit = c.units[t["unit"]]
        source = Journal(job, c.ns)

        # One writer installs a single temporary object at a time. Merging
        # attempts can require the complete old and incoming histories.
        def size(journal, path):
            stamp = _stat(journal, path)
            return stamp[-1] if stamp else 0

        ledger = sum(
            size(j, j.folder(unit) / "attempts.jsonl") for j in (source, c.journal)
        )
        files = [source.base / "immutable" / self.admission]
        files.extend(source.path(unit, i) for i in t["groups"])
        if ledger > self.temporary or any(
            size(source, p) > self.temporary for p in files
        ):
            # Treat a short storage reservation like other unavailable delivery
            # resources. No installation, no terminal scientific disposition.
            raise OSError("insufficient verifier staging space")
        parents = {key: output for key, _, _, output in authority[1]}
        installed, rejected = transport.capture_diagnostic(
            job, grant, c.ns, c.journal, unit
        )
        snapshot = _snapshot(c, grant)
        if (
            free
            and sum(p.snapshot[1] for p in self.pending.values()) + snapshot[1]
            <= self.retained
        ):
            cpu = min(free)
            # Do not let a scheduling boundary orphan an untracked future.
            previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
            try:
                future = self.readers[cpu].submit(
                    _verify, grant, rejected, snapshot, parents
                )
                self.pending[token] = _Pending(
                    cpu, future, authority, snapshot, installed, monotonic_ns() - start
                )
                return None
            except BrokenProcessPool:
                self.readers.pop(cpu).shutdown(wait=False, cancel_futures=True)
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, previous)
        # The writer already installed this return. Finish once without
        # rereading the remote mailbox or retaining a queued snapshot.
        return (
            *transport.verify_diagnostic(
                c._reader(t), t, rejected, count=installed, expected=parents
            ),
            None,
            None,
        )

    def _poll(self, token):
        pending = self.pending[token]
        if not pending.future.done():
            return None
        try:
            result = pending.future.result()
        except BrokenProcessPool:
            self.readers.pop(pending.cpu).shutdown(wait=False, cancel_futures=True)
            result = None
        except OSError:
            del self.pending[token]
            raise
        if result is None:
            del self.pending[token]
            with self.c.db:
                self.c.log("verification discarded", token=token)
            return None
        output, failed, error, _ = result
        return pending.size, output, failed, error, self.valid

    def valid(self, row):
        """Called inside the writer's immediate transaction, before deadline check."""
        token = row["token"]
        pending = self.pending[token]
        grant = json.loads(row["grant"])
        try:
            current = (
                self._authority(row, grant) == pending.authority
                and _snapshot(self.c, grant) == pending.snapshot
            )
        except (ValueError, KeyError, TypeError):
            current = False
        if not current:
            # The caller owns the transaction. Preserve the captured receipt,
            # permitting fresh verification or ordinary cutoff reconciliation.
            del self.pending[token]
            self.c.log("verification discarded", token=token)
            return False
        self.c.log(
            "readback", token=token, bytes=pending.size, elapsed_ns=pending.capture_ns
        )
        self.c.log("verification", token=token, **pending.future.result()[-1])
        return True
