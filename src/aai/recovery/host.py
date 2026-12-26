"""One-host CPU timing protocol, following Peppas, Part A v1.3 §10.

A qualified block reserves the entire participating host, including the
launcher and descendants. Only the CPU service interval is the estimand.
Development injects sentinel readings and cannot qualify a measurement host.
"""

import fcntl
import hmac
import json
import math
import mmap
import os
import platform
import resource
import secrets
import statistics
import subprocess
import sys
import time
import zlib
from contextlib import contextmanager
from hashlib import sha256
from importlib.metadata import version
from pathlib import Path

from ..design import require
from ..journal import Journal, private_dir
from ..lineage import digest
from ..readback import canonical

_SENTINEL = {"kernel": "crc32-stream-v1", "chunk_bytes": 262144, "chunks": 128}
_FILES = (
    "design/part-a.json",
    "design/recovery.csv",
    "src/aai/recovery/service.py",
    "src/aai/recovery/policies.py",
)
_ENV = {
    "PYTHONDONTWRITEBYTECODE": "1",
    "PYTHONHASHSEED": "27611",
    "CUDA_VISIBLE_DEVICES": "",
    "MKL_NUM_THREADS": "1",
    "OPENBLAS_NUM_THREADS": "1",
    "OMP_NUM_THREADS": "1",
}
_CHILD = None


def _boot():
    return sha256(Path("/proc/sys/kernel/random/boot_id").read_bytes()).hexdigest()


@contextmanager
def _lock(root, mode):
    path = private_dir(root) / ("host-" + _boot() + ".lock")
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        require(os.fstat(fd).st_uid == os.getuid(), "host lock ownership")
        fcntl.flock(fd, mode | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


@contextmanager
def shared(root):
    """Participating diagnostics and preparation may never overlap a reserved block."""
    with _lock(root, fcntl.LOCK_SH):
        yield


@contextmanager
def _pinned(cpus):
    originals = os.sched_getaffinity(0)
    require(cpus and set(cpus) <= originals, "unavailable affinity")
    try:
        os.sched_setaffinity(0, cpus)
        require(os.sched_getaffinity(0) == set(cpus), "affinity not applied")
        yield
    finally:
        os.sched_setaffinity(0, originals)


def _group():
    entry = next(
        line
        for line in Path("/proc/self/cgroup").read_text().splitlines()
        if line.startswith("0::")
    )
    directory = Path("/sys/fs/cgroup") / entry[3:].lstrip("/")
    require(directory.resolve().is_relative_to("/sys/fs/cgroup"), "cgroup namespace")
    return directory


def _mount(path):
    dev = path.stat().st_dev
    device = f"{os.major(dev)}:{os.minor(dev)}"
    records = [
        line.split() for line in Path("/proc/self/mountinfo").read_text().splitlines()
    ]
    record = max(
        (r for r in records if r[2] == device and path.is_relative_to(r[4])),
        key=lambda r: len(r[4]),
    )
    drive = Path("/sys/dev/block") / device
    media = None
    for parent in (drive.resolve(), drive.resolve().parent):
        path = parent / "queue/rotational"
        if path.is_file():
            media = "rotational" if int(path.read_text()) else "nonrotational"
            break
    fs = record[record.index("-") + 1]
    if fs == "tmpfs":
        media = "memory"
    return {
        "device": device,
        "filesystem": fs,
        "mount": digest(record[:6]),
        "medium": media,
    }


def _context(root):
    cgroup = _group()
    limits = [os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")]
    for path in (cgroup, *cgroup.parents):
        if not path.is_relative_to("/sys/fs/cgroup"):
            break
        file = path / "memory.max"
        if file.is_file() and (limit := file.read_text().strip()) != "max":
            limits.append(int(limit))
    soft = resource.getrlimit(resource.RLIMIT_AS)[0]
    if soft != resource.RLIM_INFINITY:
        limits.append(soft)
    clock = time.get_clock_info("monotonic")
    require(clock.monotonic and not clock.adjustable, "invalid service clock")
    model = next(
        (
            line.split(":", 1)[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        platform.machine(),
    )
    return {
        "boot": _boot(),
        "platform": platform.platform(),
        "model": model,
        "affinity": sorted(os.sched_getaffinity(0)),
        "device": "cpu",
        "threads": 1,
        "runtime": {
            name: version(name)
            for name in ("numpy", "torch", "torch-scatter", "torch-geometric")
        },
        "python": sys.version,
        "interpreter": digest(os.path.normpath(sys.executable)),
        "memory_ceiling_bytes": min(limits),
        "filesystem": _mount(root.resolve()),
        "code_filesystem": _mount(Path.cwd().resolve()),
        "clock": clock.implementation,
        "resolution_s": clock.resolution,
        "cache": "read-once-then-disposable-v1",
        "conditioning": list(_FILES),
        "environment": _ENV,
        "synchronization": "blocking CPU",
        "source": sha256(Path(__file__).read_bytes()).hexdigest(),
    }


def bands(pairs):
    """Position-specific calibration in ns, including a nonzero floor for zero MAD."""
    require(
        len(pairs) == 15 and all(len(pair) == 2 for pair in pairs), "15 paired readings"
    )
    intervals = []
    for values in zip(*pairs, strict=True):
        require(
            all(type(v) in (float, int) and math.isfinite(v) and v > 0 for v in values),
            "sentinel readings",
        )
        center = statistics.median(values)
        mad = statistics.median(abs(v - center) for v in values)
        half = max(0.05 * center, 5 * 1.4826 * mad)
        require(math.isfinite(half), "nonfinite sentinel band")
        intervals.append({"median": center, "mad": mad, "half_width": half})
    return intervals


def _sentinel():
    """Frozen CPU-only kernel. It has no access to the workload or any outputs."""
    chunk = bytes(range(256)) * (_SENTINEL["chunk_bytes"] // 256)
    value = 0
    start = time.monotonic_ns()
    for _ in range(_SENTINEL["chunks"]):
        value = zlib.crc32(chunk, value)
    return time.monotonic_ns() - start


def _clock(root, namespace):
    if namespace == "development":
        return None
    from ..campaign import require_clock

    return require_clock(root)


def qualify(root, namespace, cpus, *, readings=None):
    """Explicit independent calibration, prohibited in development."""
    dev = namespace == "development"
    require(
        namespace in ("production", "development") and dev == (readings is not None),
        "calibration namespace",
    )
    clock = _clock(root, namespace)
    with _lock(root, fcntl.LOCK_EX), _pinned(cpus):
        context = _context(root)
        if not dev:
            require(
                context["filesystem"]["medium"] is not None, "unknown storage medium"
            )
        pairs = (
            [list(pair) for pair in readings]
            if dev
            else [[_sentinel(), _sentinel()] for _ in range(15)]
        )
        body = {
            "schema": "n04-cpu-qualification-v1",
            "namespace": namespace,
            "context": context,
            "clock": clock,
            "kernel": _SENTINEL,
            "pairs": pairs,
            "bands": bands(pairs),
            "injected": dev,
        }
        body["stratum"] = digest(body)
        j = Journal(root, namespace, create=dev)
        return body | {"signature": j.sign(canonical(body)).hex()}


def verify(root, qualification, namespace):
    """Offline authentication is independent of the current reader's host and clock."""
    q = qualification
    body = {k: v for k, v in q.items() if k != "signature"}
    j = Journal(root, namespace)
    require(
        hmac.compare_digest(j.sign(canonical(body)).hex(), q["signature"])
        and q["schema"] == "n04-cpu-qualification-v1"
        and q["namespace"] == namespace
        and q["injected"] is (namespace == "development")
        and q["kernel"] == _SENTINEL
        and q["stratum"] == digest({k: v for k, v in body.items() if k != "stratum"})
        and q["bands"] == bands(q["pairs"]),
        "host qualification",
    )
    return q["stratum"]


def _values(file):
    return {
        k: int(v)
        for k, v in (line.split()[:2] for line in file.read_text().splitlines())
    }


def _health():
    cpu = _values(_group() / "cpu.stat")
    vm = _values(Path("/proc/vmstat"))
    ticks = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
    # Observe userspace CPU ticks of other processes on this host. Exclude
    # our supervisor. Slot workers have exited by the second observation.
    foreign = {}
    for path in Path("/proc").glob("[0-9]*/stat"):
        if int(path.parent.name) == os.getpid():
            continue
        try:
            row = path.read_text().rsplit(")", 1)[1].split()
            if int(row[20]) > 0:
                foreign[path.parent.name + "-" + row[19]] = int(row[11]) + int(row[12])
        except (FileNotFoundError, ProcessLookupError):
            continue
    return {
        "monotonic_ns": time.monotonic_ns(),
        "affinity": sorted(os.sched_getaffinity(0)),
        "swap_pages": vm["pswpin"] + vm["pswpout"],
        "throttled_us": cpu["throttled_usec"],
        "steal_ticks": int(ticks[7]),
        "cpu_ticks": list(map(int, ticks)),
        "foreign_ticks": foreign,
        "load": list(os.getloadavg()),
        "synchronized": True,
    }


def check(qualification, before, after):
    """Apply the registered screen to both readings. Duration is never a criterion."""
    q = qualification
    reasons = []
    require(
        before["reservation"] == after["reservation"]
        and before["stratum"] == after["stratum"] == q["stratum"]
        and before["position"] == "pre"
        and after["position"] == "post",
        "mismatched block brackets",
    )
    for record, band in zip((before, after), bands(q["pairs"]), strict=True):
        value = record["reading_ns"]
        if not (
            type(value) in (int, float)
            and math.isfinite(value)
            and value > 0
            and abs(value - band["median"]) <= band["half_width"]
        ):
            reasons.append(record["position"] + "_sentinel")
        if record["affinity"] != q["context"]["affinity"]:
            reasons.append("affinity")
        if record["synchronized"] is not True:
            reasons.append("synchronization")
    if after["monotonic_ns"] <= before["monotonic_ns"]:
        reasons.append("clock")
    for key in ("swap_pages", "throttled_us", "steal_ticks"):
        if before[key] != after[key]:
            reasons.append(key)
    foreign = sum(
        max(0, t - before["foreign_ticks"].get(k, 0))
        for k, t in after["foreign_ticks"].items()
    )
    if foreign:
        reasons.append("foreign_load")
    return {
        "valid": not reasons,
        "reasons": sorted(set(reasons)),
        "foreign_cpu_ticks": foreign,
    }


class Reservation:
    def __init__(self, root, q, fd):
        self.root = root
        self.q = q
        self.fd = fd
        self.token = secrets.token_hex(16)
        self.position = 0
        self.synchronized = True

    def _bracket(self, index, reading):
        require(self.fd is not None and self.position == index, "reservation order")
        dev = self.q["injected"]
        if dev:
            reading = self.q["bands"][index]["median"] if reading is None else reading
        else:
            require(reading is None, "injected measurement")
            reading = _sentinel()
        observation = _health()
        observation["synchronized"] = self.synchronized
        if dev:
            # Inject neutral external conditions in the fixture while retaining
            # actual Linux observations separately for development inspection.
            observation["observed"] = {
                k: observation[k]
                for k in ("foreign_ticks", "swap_pages", "throttled_us", "steal_ticks")
            }
            observation.update(
                foreign_ticks={}, swap_pages=0, throttled_us=0, steal_ticks=0
            )
        self.position += 1
        return observation | {
            "stratum": self.q["stratum"],
            "reading_ns": reading,
            "reservation": self.token,
            "position": ("pre", "post")[index],
        }

    def pre(self, reading=None):
        return self._bracket(0, reading)

    def post(self, reading=None):
        return self._bracket(1, reading)

    def check(self, before, after):
        require(before["reservation"] == self.token, "wrong reservation")
        return check(self.q, before, after)

    def launch(self, request):
        require(self.fd is not None and self.position == 1, "unbracketed launch")
        require(
            verify(self.root, self.q, self.q["namespace"]) == self.q["stratum"]
            and _clock(self.root, self.q["namespace"]) == self.q["clock"]
            and _context(self.root) == self.q["context"],
            "host class changed",
        )
        try:
            return _launch(request, self)
        except LaunchError as exc:
            self.synchronized &= not exc.external
            raise


@contextmanager
def reserve(root, qualification):
    """Acquire one boot-specific exclusion lock, inherited through every worker."""
    q = qualification
    verify(root, q, q["namespace"])
    with _lock(root, fcntl.LOCK_EX) as fd, _pinned(q["context"]["affinity"]):
        require(
            _clock(root, q["namespace"]) == q["clock"]
            and _context(root) == q["context"],
            "stale host",
        )
        slot = Reservation(root, q, fd)
        try:
            yield slot
        finally:
            slot.fd = None


def _usage():
    io = {k.rstrip(":"): v for k, v in _values(Path("/proc/self/io")).items()}
    memory = {
        line.split()[0].rstrip(":"): int(line.split()[1]) * 1024
        for line in Path("/proc/self/smaps_rollup").read_text().splitlines()
        if line.startswith(("Rss:", "Pss:"))
    }
    return {
        "rss_bytes": memory["Rss"],
        "pss_bytes": memory["Pss"],
        "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        "read_bytes": io["read_bytes"],
        "write_bytes": io["write_bytes"],
        "logical_read_bytes": io["rchar"],
        "logical_write_bytes": io["wchar"],
    }


def _warmup(w):
    """Use an independently initialized operator and a reserved synthetic ID."""
    from ..evaluation import ScoreInput
    from ..operators import Event, generated
    from ..operators.fingerprints import rng_state, set_rng

    case = w.case
    pin = case.op.identity()
    saved = rng_state("cpu")
    try:
        disposable = generated(case.model, case.dataset, 991, 5, (2, 3, 4))
        feature = (0.0,) if case.model == "M1" else (0.25, 0.5, -0.5, -0.25)
        eid = 2**62
        require(
            eid not in case.op.events and all(e.eid != eid for e in w.events),
            "warmup overlap",
        )
        disposable.step(Event(eid, 0, 2, 1, 1, feature))
        disposable.score(ScoreInput(0, 2, (2, 3, 4), ((0, 3),)))
    finally:
        set_rng(saved, "cpu")
    require(case.op.identity() == pin, "setup changed ready S0 or RNG")


def _sync():
    import torch

    # These are blocking CPU operators. Synchronization is a no-op on a
    # synchronous CPU backend. An asynchronous device cannot use this stratum.
    try:
        require(
            torch.get_num_threads() == torch.get_num_interop_threads() == 1
            and torch.get_default_device().type == "cpu",
            "synchronization class",
        )
        torch.cpu.synchronize()
    except (ValueError, RuntimeError, OSError):
        if _CHILD is not None:
            _CHILD["meter"][8] = 1
        raise


def measure(w, policy, pool_bytes, profile=False):
    """Measure one service. The parent records launch and independent audit separately."""
    from . import service

    require(
        w.case.namespace == "development"
        or (_CHILD is not None and _CHILD["namespace"] == "production"),
        "unreserved measurement",
    )
    warm = time.monotonic_ns()
    _warmup(w)
    timing = {
        "warmup_ns": time.monotonic_ns() - warm,
        "allocator_peak_bytes": None,
        "network_bytes": None,
        "device": "cpu",
        "clock": "monotonic_ns",
        "io_scope": "process counters bracketing service, including probes",
        "peak_scope": "process through completion of service",
        "memory_samples": "RSS and PSS at the two service boundaries",
    }
    marks = {}

    def started():
        marks["pre"] = _usage()
        _sync()
        marks["cpu"] = time.process_time_ns()
        marks["start"] = time.monotonic_ns()

    def finished():
        _sync()
        timing["service_ns"] = time.monotonic_ns() - marks["start"]
        timing["cpu_ns"] = time.process_time_ns() - marks["cpu"]
        marks["post"] = _usage()

    def progress(served):
        if _CHILD is not None:
            _CHILD["meter"][:8] = served.to_bytes(8, "big")

    result = service.run(
        w,
        policy,
        pool_bytes,
        profile=profile,
        started=started,
        finished=finished,
        progress=progress,
    )
    before, after = marks["pre"], marks["post"]
    timing.update(
        pre=before,
        post=after,
        peak_rss_bytes=after["peak_rss_bytes"],
        synchronized=True,
    )
    for name in (
        "read_bytes",
        "write_bytes",
        "logical_read_bytes",
        "logical_write_bytes",
    ):
        timing[name] = after[name] - before[name]
    require(
        timing["service_ns"] > 0
        and (not profile or sum(result["profile"].values()) <= timing["service_ns"]),
        "service clock",
    )
    return {"result": result, "timing": timing}


class LaunchError(RuntimeError):
    def __init__(self, reason, launch):
        self.launch = launch
        self.served = launch["served"]
        self.external = launch["sync_failure"]
        super().__init__(reason)


def _launch(request, reservation=None):
    """Keep the live lock in the worker if its supervisor exits unexpectedly."""
    namespace = request["namespace"]
    require(
        namespace
        == ("development" if reservation is None else reservation.q["namespace"]),
        "launcher namespace",
    )
    context = {"request": request, "parent": os.getpid()}
    fds = []
    if reservation is not None:
        context.update(
            root=str(reservation.root),
            qualification=reservation.q,
            lock=reservation.fd,
            reservation=reservation.token,
        )
        fds.append(reservation.fd)
    meter = os.memfd_create("service-progress")
    try:
        os.ftruncate(meter, 9)
        context["meter"] = meter
        payload = canonical(context)
        start = time.monotonic_ns()
        env = os.environ | _ENV | {"PYTHONPATH": str(Path("src").resolve())}
        with subprocess.Popen(
            [sys.executable, "-B", "-m", "aai.recovery.host"],
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            pass_fds=(*fds, meter),
        ) as proc:
            try:
                output, err = proc.communicate(
                    payload, timeout=request.get("timeout_seconds")
                )
                timeout = False
            except subprocess.TimeoutExpired:
                proc.kill()
                output, err = proc.communicate()
                timeout = True
            meta = {
                "pid": proc.pid,
                "elapsed_ns": time.monotonic_ns() - start,
                "returncode": proc.returncode,
                "served": int.from_bytes(os.pread(meter, 8, 0), "big"),
                "reservation": context.get("reservation"),
                "sync_failure": bool(os.pread(meter, 1, 8)[0]),
                "ipc_output_bytes": len(output),
                "ipc_input_bytes": len(payload),
                "timeout": timeout,
            }
        if proc.returncode or timeout:
            reason = "timeout" if timeout else "worker exited " + str(proc.returncode)
            meta["error_tail"] = err.decode(errors="replace")[-2048:]
            raise LaunchError(reason, meta)
        message = json.loads(output)
        meta.update(message["process"])
        meta["interpreter_ns"] = meta.pop("entry_ns") - start
        result = message["result"]
        if reservation is not None:
            require(
                meta["context"] == reservation.q["context"], "actual timing stratum"
            )
            result["stratum"] = reservation.q["stratum"]
        return result | {"launch": meta}
    finally:
        os.close(meter)


def launch(request):
    """Unreserved direct invocations are confined to development."""
    return _launch(request)


def check_ticket(root, ticket):
    require(
        _CHILD is not None
        and _CHILD["root"] == root.resolve()
        and _CHILD["reservation"] == ticket["reservation"]
        and _CHILD["stratum"] == ticket["stratum"],
        "foreign reservation",
    )


def _child():
    global _CHILD
    entered = time.monotonic_ns()
    context = json.load(sys.stdin)
    request = context["request"]
    require(os.getppid() == context["parent"], "supervisor changed")
    namespace = request["namespace"]
    observed = None
    if "reservation" in context:
        q = context["qualification"]
        root = Path(context["root"])
        verify(root, q, namespace)
        observed = _context(root)
        lock = root / ("host-" + _boot() + ".lock")
        require(
            observed == q["context"]
            and _clock(root, namespace) == q["clock"]
            and os.path.samestat(lock.stat(), os.fstat(context["lock"])),
            "reserved child",
        )
        fcntl.flock(context["lock"], fcntl.LOCK_EX | fcntl.LOCK_NB)
    else:
        require(namespace == "development", "unreserved production")
    prep = time.monotonic_ns()
    size = 0
    for name in _FILES:
        with Path(name).open("rb") as stream:
            while block := stream.read(131072):
                size += len(block)
    prepared = time.monotonic_ns()
    from .commands import child

    with mmap.mmap(context["meter"], 9) as meter:
        _CHILD = {
            "namespace": namespace,
            "meter": meter,
            "root": root.resolve() if observed else None,
            "reservation": context.get("reservation"),
            "stratum": q["stratum"] if observed else None,
        }
        before = time.monotonic_ns()
        result = child(request)
        stop = time.monotonic_ns()
        _CHILD = None
    if observed is not None:
        require(observed == _context(root), "worker host changed")
    process = {
        "context": observed,
        "entry_ns": entered,
        "preparation_ns": prepared - prep,
        "read_only_bytes": size,
        "worker_ns": stop - before,
        "process_cpu_ns": time.process_time_ns(),
        "usage": _usage(),
    }
    sys.stdout.buffer.write(canonical({"process": process, "result": result}))


if __name__ == "__main__":
    # Ensure commands.child and measure share one copy of the process context.
    sys.modules[__spec__.name] = sys.modules[__name__]
    _child()
