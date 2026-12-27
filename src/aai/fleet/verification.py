"""Bounded read-only verification. Only the controller can publish a result."""

import ctypes
import hmac
import json
import os
import resource
import signal
import stat
import struct
import sys
from concurrent.futures import Future, ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path, PurePosixPath
from time import monotonic_ns, time_ns

from ..design import read_design, require
from ..journal import Journal, encode
from ..lineage import digest
from ..recovery.host import _ENV
from ..sealed import development_projection, receive_development
from . import capsule, transport


def _core(cpu):
    folder = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
    return tuple(
        int((folder / f).read_text()) for f in ("physical_package_id", "core_id")
    )


def _initialize(cpu, memory_bytes, directories=()):
    os.sched_setaffinity(0, {cpu})
    resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    from ..scan import qualification

    scanner = qualification()
    files = ()
    environment = dict(_ENV)
    if scanner:
        path = Path(os.environ["AAI_SCAN_MANIFEST"])
        files = (path, path.with_name("_aai_scan.so"))
        environment.update(AAI_SCAN_MANIFEST=str(path), AAI_SCAN_SHA256=scanner)
    os.environ.clear()
    os.environ.update(environment)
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
        # outside the permitted read tree. Only Python, source and the register
        # are needed after initialization.
        for path in files:
            handle = os.open(path, os.O_PATH | os.O_NOFOLLOW)
            try:
                require(
                    libc.syscall(445, fd, 1, struct.pack("=Qi", 1 << 2, handle), 0)
                    == 0,
                    "verifier scanner scope",
                )
            finally:
                os.close(handle)
        for path in (
            sys.prefix,
            sys.base_prefix,
            Path(__file__).parents[1],
            Path("design"),
            *directories,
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
    return os.getpid(), tuple(os.sched_getaffinity(0))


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


class _Path(PurePosixPath):
    """The journal decoder sees only the immutable bytes in this handoff."""

    def __init__(self, files, *parts):
        self.files = files
        super().__init__(*parts)

    def with_segments(self, *parts):
        return _Path(self.files, *parts)

    def exists(self):
        return str(self) in self.files

    is_file = exists

    def glob(self, pattern):
        require(pattern == "*.group", "unexpected snapshot request")
        return (
            self / Path(k).name
            for k in self.files
            if k.endswith(".group") and Path(k).parent == self
        )

    def read_bytes(self):
        return self.files[str(self)]


class _ReadOnly:
    """Reuse the exact journal decoder without a root, signing key or writer.

    The owner authenticates the native MACs. Only public content hashes travel
    with the sealed input on the private process channel.
    """

    folder, path, attach, load, seed = (
        Journal.folder,
        Journal.path,
        Journal.attach,
        Journal.load,
        Journal.seed,
    )
    namespace = "development"

    def __init__(self, files, histories):
        self.base = _Path(files)
        self.members, self.observed = {}, {}
        self.histories = histories

    def attempts(self, unit):
        return json.loads(self.histories[unit.key])

    @staticmethod
    def sign(body):
        return sha256(body).digest()


def _dependencies(c, grant):
    """A sibling append is harmless. A change to this child's history is not."""
    j, t = c.journal, grant["task"]
    paths = [j.base / "immutable" / grant["admission"]]
    histories = {}
    transition = getattr(c, "continuation", None)
    if transition:
        # Capture also depends on the admitted original S0 and the exact
        # two-signature statement used to interpret the inherited bytes.
        from hashlib import sha256

        from .continuation import FILE

        histories["continuation"] = sha256((c.folder / FILE).read_bytes()).digest()
        for record in transition["prior"]["comparison"].values():
            if record["member"] == t["member"]:
                paths.append(j.base / "immutable" / record["admission"])
                break
    for unit in _units(c.units, t):
        history = j.attempts(unit)
        if unit.family == "isolated":
            history = [line for line in history if line["child"] in t["groups"]]
            paths.extend(j.path(unit, i) for i in t["groups"])
        else:
            paths.extend(sorted(j.folder(unit).glob("*.group")))
        histories[unit.key] = encode(history)
    stamps = tuple((str(p.relative_to(j.base)), _stat(j, p)) for p in paths)
    return stamps, histories


def _copy(c, stamps):
    files = {}
    for key, stamp in stamps:
        if stamp is None:
            continue
        path = c.journal.base / key
        data = path.read_bytes()
        body = memoryview(data)[32:]
        require(
            len(data) > 32
            and hmac.compare_digest(c.journal.sign(body), data[:32])
            and _stat(c.journal, path) == stamp,
            "snapshot dependency changed",
        )
        files[key] = sha256(body).digest() + body
    return files


def _binding(grant, rejected, parents, projection, files, histories, scope):
    """The owner binds every delegated operand, including the projected input."""
    return digest(
        [
            grant,
            rejected,
            scope,
            sha256(projection).hexdigest(),
            {name: sha256(data).hexdigest() for name, data in parents.items()},
            {name: sha256(data).hexdigest() for name, data in histories.items()},
            {path: packet[:32].hex() for path, packet in files.items()},
        ]
    )


_ancestors = (None, {})


def _verify(
    grant, rejected, parents, projection, files, histories, scope, binding, submitted
):
    global _ancestors
    start = monotonic_ns()
    from ..worker import Worker

    deadline = transport.deadline(grant)
    if deadline <= time_ns():
        return None
    signal.setitimer(signal.ITIMER_REAL, max(1e-6, (deadline - time_ns()) / 1e9))
    try:
        reused = False
        try:
            require(
                _binding(grant, rejected, parents, projection, files, histories, scope)
                == binding,
                "changed verification handoff",
            )
            case = receive_development(projection, grant)
            reader = Worker(
                read_design(), case, _ReadOnly(files, histories), readonly=True
            )
            reused = scope is not None and _ancestors[0] == scope
            cache = _ancestors[1] if reused else {}
            _ancestors = (None, {})
            _, output, failed = transport.verify_diagnostic(
                reader, grant["task"], rejected, expected=parents, cache=cache
            )
            if scope is not None:
                _ancestors = (scope, cache)
            error = None
        except (ValueError, KeyError, TypeError, IndexError, RuntimeError) as exc:
            output, failed, error = None, None, f"{type(exc).__name__} {exc}"
        return (
            output,
            failed,
            error,
            {
                "pid": os.getpid(),
                "reused_inputs": reused,
                "elapsed_ns": monotonic_ns() - start,
                "queue_ns": start - submitted,
                "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            },
        )
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


@dataclass
class _Pending:
    cpu: int
    future: Future
    authority: tuple
    snapshot: tuple
    size: int
    retained: int
    submitted: int
    sequence: int
    recorded: bool = False


class VerificationPool:
    """One running and at most one waiting immutable return per isolated core."""

    detached = True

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
            (cores or not self.detached)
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

        self.fd = None
        self.projection = None
        self.parents = None
        self.sweep = 0

    def _log(self, event, **detail):
        with self.c.db:
            self.c.log(event, **detail)

    def __enter__(self):
        require(
            getattr(self.c, "verification", None) is None, "duplicate verification pool"
        )
        start = monotonic_ns()
        try:
            # Lost writer. Only unresolved reader work is accounted here.
            # The signed mailbox remains the source for fresh readback.
            for sequence, token in self.c.db.execute("""
                select e.seq,json_extract(e.detail,'$.token') from events e
                where e.event='verification submitted' and e.seq not in
                (select json_extract(detail,'$.submission') from events
                   where event in ('verification','verification lost') and
                   json_extract(detail,'$.submission') is not null)""").fetchall():
                self._log(
                    "verification lost",
                    token=token,
                    submission=sequence,
                    reason="writer restart",
                    elapsed_ns=None,
                )
            if self.detached:
                self.fd = os.eventfd(0, os.EFD_NONBLOCK | os.EFD_CLOEXEC)
            futures = {}
            for cpu in self.cores:
                executor = self.readers[cpu] = ProcessPoolExecutor(
                    max_workers=1,
                    mp_context=get_context("spawn"),
                    initializer=_initialize,
                    initargs=(cpu, self.memory),
                )
                futures[cpu] = executor.submit(_identity)
            os.sched_setaffinity(0, self.writer)
            for cpu, f in futures.items():
                _, cpus = f.result(timeout=90)
                require(cpus == (cpu,), "verifier affinity")
            self.c.verification = self
            self._log(
                "verification startup",
                elapsed_ns=monotonic_ns() - start,
                readers=len(self.cores),
            )
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *exc):
        self.c.verification = None
        os.sched_setaffinity(0, self.allowed)
        for executor in self.readers.values():
            executor.shutdown(wait=True, cancel_futures=True)
        for token, p in list(self.pending.items()):
            self._record(token, p)
            if self.c.db.execute(
                "select 1 from attempts where token=? and ended is null", (token,)
            ).fetchone():
                self._log("verification discarded", token=token, reason="shutdown")
        if self.fd is not None:
            os.close(self.fd)
        self.pending.clear()
        self.parents = self.projection = None

    def _wake(self, _):
        os.eventfd_write(self.fd, 1)

    def _record(self, token, p):
        if not p.recorded:
            if (
                p.future.cancelled()
                or p.future.exception()
                or p.future.result() is None
            ):
                self._log(
                    "verification lost",
                    token=token,
                    submission=p.sequence,
                    elapsed_ns=None,
                    observed_ns=monotonic_ns() - p.submitted,
                )
            else:
                self._log(
                    "verification",
                    token=token,
                    submission=p.sequence,
                    **p.future.result()[-1],
                )
            p.recorded = True

    def discard_inactive(self):
        for token, p in list(self.pending.items()):
            if p.future.done():
                row = self.c.db.execute(
                    "select status,ended from attempts where token=?", (token,)
                ).fetchone()
                if not row or row["ended"] is not None:
                    self._record(token, p)
                    if not row or row["status"] == "unresolved":
                        self._log(
                            "verification discarded", token=token, reason="cutoff"
                        )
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
            or grant["runtime"] != lane["runtime"]
            or grant["generation"] != row["generation"]
            or grant["lane"] != row["lane"]
            or grant["placement"] != _placement(lane)
            or grant["task"]["key"] != row["id"]
            or any(
                current[k] != row[k]
                for k in ("receipt", "grant", "generation", "expires", "beat")
            )
        ):
            return None
        decision = capsule.manifest(c.journal, grant["admission"])["decision"]
        if (
            digest(decision["runtime"]) != grant["runtime"]
            or "/".join(map(str, decision["member"])) != grant["task"]["member"]
            or decision["namespace"] != c.ns
            or decision["role"] != "diagnosis"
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
        return (
            tuple(current),
            tuple(parents),
            digest(lane),
            live["start"],
            _stat(c.journal, c.journal.base / "authority.key"),
        )

    def diagnostic(self, row, grant, job):
        token = row["token"]
        if token in self.pending:
            return self._poll(token)
        start = monotonic_ns()
        loads = {
            cpu: sum(p.cpu == cpu for p in self.pending.values())
            for cpu in self.readers
        }
        cpu = min(loads, key=loads.get) if loads else None
        if cpu is not None and loads[cpu] >= 2:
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
        files = [source.base / "immutable" / grant["admission"]]
        files.extend(source.path(unit, i) for i in t["groups"])
        if ledger > self.temporary or any(
            size(source, p) > self.temporary for p in files
        ):
            raise OSError("insufficient verifier staging space")
        parents = {k: output for k, _, _, output in authority[1]}
        installed, rejected = transport.capture_diagnostic(
            job, grant, c.ns, c.journal, unit
        )
        stamps, histories = snapshot = _dependencies(c, grant)
        retained = sum(s[-1] for _, s in stamps if s) + sum(
            map(len, histories.values())
        )
        if cpu is not None:
            if self.projection is None or self.projection[0] != grant["admission"]:
                case = c._reader(t).case
                require(case.key == grant["admission"], "foreign admission")
                self.projection = (case.key, development_projection(case))
            retained += len(self.projection[1]) + sum(map(len, parents.values()))
        fits = (
            retained + sum(p.retained for p in self.pending.values()) <= self.retained
        )
        if not fits:
            # Release the projection and do not cache an oversize inline result.
            # The existing synchronous readback can still stream from disk.
            self.projection = None
            self.parents = None
            cpu = None
        files = _copy(c, stamps) if cpu is not None else None
        # Lane and child authorization stay local to each result. Only the
        # exact ancestral inputs and accepted parent generations are shared.
        scope = None
        if unit.family == "isolated" and fits:
            scope = digest(
                [
                    self.sweep,
                    grant["admission"],
                    grant["code"],
                    grant["runtime"],
                    unit.key,
                    authority[3:],
                    [
                        (k, g, token, sha256(data).hexdigest())
                        for k, g, token, data in authority[1]
                    ],
                    [
                        (k, s)
                        for k, s in stamps
                        if not k.startswith(digest(unit.key) + "/")
                    ],
                    {
                        k: sha256(v).hexdigest()
                        for k, v in histories.items()
                        if k != unit.key
                    },
                ]
            )
        if cpu is not None:
            binding = _binding(
                grant, rejected, parents, self.projection[1], files, histories, scope
            )
        self._log(
            "capture",
            token=token,
            bytes=installed,
            elapsed_ns=monotonic_ns() - start,
            retained_bytes=retained if cpu is not None else 0,
        )
        if cpu is None:
            reader = c._reader(t)
            require(reader.case.key == grant["admission"], "foreign admission")
            # Immutable ancestors can be reused within one collection sweep.
            # No child, branch or computed answer is shared between returns.
            reused = (
                scope is not None
                and self.parents is not None
                and self.parents[0] == scope
            )
            cache = self.parents[1] if reused else {}
            self.parents = None
            started = monotonic_ns()
            try:
                result = transport.verify_diagnostic(
                    reader, t, rejected, count=installed, expected=parents, cache=cache
                )
            finally:
                self._log(
                    "verification",
                    token=token,
                    elapsed_ns=monotonic_ns() - started,
                    queue_ns=0,
                    reused_inputs=reused,
                    pid=os.getpid(),
                )
            if scope is not None:
                self.parents = (scope, cache)
            return (*result, None, lambda r: self._valid(r, authority, snapshot))
        # The writer records a durable submission before handing work to the reader.
        previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        try:
            submitted = monotonic_ns()
            with c.db:
                seq = c.log("verification submitted", token=token)
            future = self.readers[cpu].submit(
                _verify,
                grant,
                rejected,
                parents,
                self.projection[1],
                files,
                histories,
                scope,
                binding,
                submitted,
            )
            self.pending[token] = _Pending(
                cpu, future, authority, snapshot, installed, retained, submitted, seq
            )
            future.add_done_callback(self._wake)
        except BrokenProcessPool:
            self.readers.pop(cpu).shutdown(wait=False, cancel_futures=True)
            self._log(
                "verification lost",
                token=token,
                submission=seq,
                elapsed_ns=None,
                reason="unavailable process",
            )
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous)
        return None

    def _poll(self, token):
        p = self.pending[token]
        if not p.future.done():
            return None
        self._record(token, p)
        try:
            result = p.future.result()
        except BrokenProcessPool:
            reader = self.readers.pop(p.cpu, None)
            if reader is not None:
                reader.shutdown(wait=False, cancel_futures=True)
            result = None
        except OSError:
            del self.pending[token]
            raise
        if result is None:
            del self.pending[token]
            return None
        output, failed, error, _ = result
        return (
            p.size,
            output,
            failed,
            error,
            lambda row: self._valid(row, p.authority, p.snapshot),
        )

    def _valid(self, row, authority, snapshot):
        """Recheck inside the immediate writer transaction before deadline evaluation."""
        start = monotonic_ns()
        token = row["token"]
        grant = json.loads(row["grant"])
        try:
            current = (
                self._authority(row, grant) == authority
                and _dependencies(self.c, grant) == snapshot
            )
        except (ValueError, TypeError, KeyError):
            current = False
        self.c.log("revalidation", token=token, elapsed_ns=monotonic_ns() - start)
        if not current:
            self.pending.pop(token, None)
            self.c.log("verification discarded", token=token, reason="stale")
        return current


class SerialVerification(VerificationPool):
    """The same admission and final fences on the protected controller core."""

    detached = False

    def __init__(self, controller, *, retained_bytes, temporary_bytes):
        super().__init__(
            controller,
            cores=(),
            retained_bytes=retained_bytes,
            temporary_bytes=temporary_bytes,
            memory_bytes=1,
        )


def _sandbox(cpu, memory, directories):
    """Refuse the optional process if kernel isolation cannot be established."""
    import errno

    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.restype = ctypes.c_void_p
    context = ctypes.c_void_p(lib.seccomp_init(0x7FFF0000))
    require(context.value, "missing syscall filter")
    try:
        for name in (
            "socket",
            "socketpair",
            "connect",
            "bind",
            "listen",
            "accept",
            "accept4",
            "io_uring_setup",
            "io_uring_enter",
            "io_uring_register",
            "fork",
            "vfork",
            "clone",
            "clone3",
            "execve",
            "execveat",
            "ptrace",
            "process_vm_readv",
            "process_vm_writev",
            "pidfd_getfd",
            "kill",
            "tkill",
            "tgkill",
            "pidfd_send_signal",
            "sched_setaffinity",
            "setns",
            "unshare",
            "mount",
            "open_by_handle_at",
            "keyctl",
            "bpf",
            "chmod",
            "fchmod",
            "fchmodat",
            "fchmodat2",
            "chown",
            "fchown",
            "fchownat",
            "lchown",
            "setxattr",
            "lsetxattr",
            "fsetxattr",
            "removexattr",
            "lremovexattr",
            "fremovexattr",
            "utime",
            "utimes",
            "utimensat",
            "futimesat",
            "prlimit64",
            "setrlimit",
        ):
            number = lib.seccomp_syscall_resolve_name(name.encode())
            if number >= 0:
                require(
                    lib.seccomp_rule_add(context, 0x50000 | errno.EPERM, number, 0)
                    == 0,
                    "verifier syscall restriction",
                )
        _initialize(cpu, memory, directories)
        require(lib.seccomp_load(context) == 0, "verifier syscall isolation")
    finally:
        lib.seccomp_release(context)


def _child(parent, fd, cpu, memory, deadline, scope, reader, task, rejected, parents):
    """One trusted fork, with a bounded JSON result pipe as its only open descriptor."""
    code = 78
    try:
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGALRM, signal.SIGTERM})
        libc = ctypes.CDLL(None)
        require(
            libc.prctl(1, signal.SIGKILL, 0, 0, 0) == 0 and os.getppid() == parent,
            "lost parent",
        )
        signal.setitimer(signal.ITIMER_REAL, max(1e-6, (deadline - time_ns()) / 1e9))
        # Do not call sqlite close in a fork. Drop the duplicated descriptors,
        # including the controller lock, secrets, database, sockets and stdio.
        import errno

        for inherited in map(int, os.listdir("/proc/self/fd")):
            if inherited != fd:
                try:
                    os.close(inherited)
                except OSError as exc:
                    if exc.errno != errno.EBADF:
                        raise
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        journal = reader.journal
        require(getattr(journal, "merged", True), "different ancestral journal")
        directories = [journal.base / "immutable"]
        directories.extend(journal.folder(u) for u in _units(reader.units, task))
        _sandbox(cpu, memory, directories)
        require(os.sched_getaffinity(0) == {cpu}, "changed reader affinity")
        code = 70
        _, output, failed = transport.verify_diagnostic(
            reader, task, rejected, expected=parents
        )
        payload = memoryview(encode([scope, output, failed]))
        require(len(payload) <= _RESULT_LIMIT, "oversized response")
        while payload:
            payload = payload[os.write(fd, payload) :]
        code = 0
    finally:
        # Even a failed setup must never unwind into the inherited writer.
        os._exit(code)


_RESULT_LIMIT = 1 << 20


@dataclass
class Readback:
    """One process per captured return. No persistent mutable predictor state."""

    token: str
    scope: str
    cpu: int
    pid: int
    fd: int
    until: int
    submitted: int
    payload: bytearray
    status: int | None = None

    @classmethod
    def start(cls, cpu, memory, grant, scope, reader, rejected, parents):
        # Forking a process with a live numerical thread pool is unsafe.
        if (
            type(cpu) is not int
            or cpu < 0
            or type(memory) is not int
            or memory <= 0
            or len(os.listdir("/proc/self/task")) != 1
            or _core(cpu) in {_core(other) for other in os.sched_getaffinity(0)}
            or os.sysconf("SC_PAGE_SIZE")
            * int(Path("/proc/self/statm").read_text().split()[0])
            >= memory
        ):
            return None
        now = time_ns()
        end = transport.deadline(grant)
        until = min(end, now + end - grant["stop"])
        if until <= now:
            return None
        parent = os.getpid()
        read, write = os.pipe()
        try:
            os.set_blocking(read, False)
            pid = os.fork()
            if pid == 0:
                _child(
                    parent,
                    write,
                    cpu,
                    memory,
                    until,
                    scope,
                    reader,
                    grant["task"],
                    rejected,
                    parents,
                )
                os._exit(70)
        except BaseException:
            os.close(read)
            raise
        finally:
            os.close(write)
        return cls(
            grant["token"], scope, cpu, pid, read, until, monotonic_ns(), bytearray()
        )

    def close(self):
        if self.status is None:
            try:
                os.kill(self.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            _, self.status = os.waitpid(self.pid, 0)
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1

    def poll(self):
        """None is pending, False means discard and perform a fresh serial read."""
        if time_ns() >= self.until:
            self.close()
            return False
        while True:
            try:
                chunk = os.read(self.fd, 65536)
            except BlockingIOError:
                return None
            if not chunk:
                break
            self.payload.extend(chunk)
            if len(self.payload) > _RESULT_LIMIT:
                self.close()
                return False
        done, self.status = os.waitpid(self.pid, os.WNOHANG)
        if not done:
            self.status = None
            return None
        self.close()
        if self.status != 0:
            return False
        scope, output, failed = json.loads(self.payload)
        require(scope == self.scope, "unrelated reader result")
        return {int(i): v for i, v in output.items()}, {
            int(i): v for i, v in failed.items()
        }
