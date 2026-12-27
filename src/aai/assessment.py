"""Independent, model-free whole-member reads for a drained diagnostic fleet.

The owner opens admissions and authenticates each native journal packet. A
fresh reader sees a single projection, the complete member graph and a
read-only stream of content-addressed operands. Only the owner writes.
"""

import fcntl
import json
import os
import resource
import secrets
import signal
import sqlite3
import struct
import subprocess
import sys
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from time import monotonic_ns, time_ns
from types import SimpleNamespace

from . import publication, scan
from .design import require
from .fleet import authority, budget, continuation, verification
from .journal import Journal, atomic, encode
from .lineage import digest, fields
from .recovery import host


def _ledger(root, code):
    path = root / "fleet/control.sqlite"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("begin")
        mode, ns, version, report, _ = db.execute("select * from control").fetchone()
        require(
            (mode, ns, version, report) == ("paused", "production", code, None)
            and not db.execute("select 1 from attempts where ended is null").fetchone()
            and not db.execute(
                "select 1 from requests where state in ('pending','approved')"
            ).fetchone(),
            "active controller during assessment",
        )
        return digest(
            [
                db.execute("select epoch from progress").fetchone(),
                db.execute(
                    "select id,generation,state from tasks order by id"
                ).fetchall(),
            ]
        )


def approved(root, clock):
    """Assessment has its own post-drain interval, independent of lane expiry."""
    from .fleet import standing

    folder = root / "fleet"
    if "continuation" not in clock:
        return None
    lanes = budget.approved(folder, "lanes")
    if "standing" not in lanes:
        return None
    fields(lanes, clock=clock, code=budget.code())
    contract = standing.load(folder, lanes)
    if "assessment" not in contract:
        return None
    require(not (folder / "revoked").exists(), "revoked assessment")
    permit = authority.enrolled(folder, contract["permit"])
    inventory = authority.enrolled_binding(folder, budget.approved(folder, "binding"))
    controller = authority.role(permit, "controller")
    specs = contract["assessment"]
    require(type(specs) is list and specs, "missing assessment readers")
    occupied, names = set(), set()
    memory, width = Counter(), Counter()
    for spec in specs:
        ident, cpu = spec["host_id"], spec["cpu"]
        h = permit["hosts"][ident]
        fields(spec, boot=inventory["boots"][ident])
        local = ident == controller
        require(
            h["role"] in ("controller", "worker")
            and type(cpu) is int
            and cpu >= 0
            and spec["name"]
            and spec["name"] not in names
            and spec["core"]
            and (ident, spec["core"]) not in occupied
            and budget.natural(spec["memory"])
            and time_ns()
            < spec["until_ns"]
            <= min(h["until_ns"], contract["capacity"]["expires_ns"]),
            "invalid assessment partition",
        )
        if "cpu_cores" in h:
            require(spec["core"] == h["cpu_cores"][str(cpu)], "changed assessment core")
        if local:
            require(
                ("reader_cpus" not in h or cpu in h["reader_cpus"])
                and "command" not in spec
                and spec["boot"] == host._boot()
                and cpu in os.sched_getaffinity(0)
                and spec["core"] == _core(cpu),
                "local assessment placement",
            )
        else:
            argv = spec["command"]
            require(
                isinstance(argv, list)
                and argv
                and Path(argv[0]).is_absolute()
                and all(isinstance(s, str) for s in argv)
                and (
                    cpu in h.get("worker_cpus", []) + h.get("reader_cpus", [])
                    or any(
                        slot["host_id"] == ident
                        and slot["cpu"] == cpu
                        and slot["core"] == spec["core"]
                        for slot in contract["capacity"]["slots"].values()
                    )
                ),
                "unapproved remote assessment",
            )
        memory[ident] += spec["memory"]
        width[ident] += 1
        require(
            ("memory" not in h or memory[ident] <= h["memory"])
            and ("width" not in h or width[ident] <= h["width"]),
            "overcommitted assessment",
        )
        occupied.add((ident, spec["core"]))
        names.add(spec["name"])
    require(
        memory[controller]
        <= contract.get("assessment_memory", contract["capture"]["memory"]),
        "local assessment memory",
    )
    loads = contract.get("assessment_ns", {})
    require(
        not loads
        or (
            loads.keys() == contract["capacity"]["admissions"].keys()
            and all(budget.natural(v) for v in loads.values())
        ),
        "incomplete assessment weights",
    )
    return {
        "admissions": contract["capacity"]["admissions"],
        "weights": loads,
        "readers": specs,
        "placement": digest(lanes),
        "code": lanes["code"],
        "ledger": _ledger(root, lanes["code"]),
    }


def _core(cpu):
    return "/".join(map(str, verification._core(cpu)))


def _stamp(path):
    try:
        s = path.lstat()
    except FileNotFoundError:
        return None
    require(not path.is_symlink(), "indirect assessment input")
    return (s.st_dev, s.st_ino, s.st_size, s.st_ctime_ns, s.st_mtime_ns)


def _snapshot(j, owned, worker):
    """No packet is read on a stamp match alone, including staged packets."""
    stamps = {}
    seeds = [worker.case.key]
    if getattr(worker, "original", None):
        seeds.append(worker.projection.key)
    for pin in seeds:
        p = j.base / "immutable" / pin
        stamps[p] = _stamp(p)
    if j.namespace == "production":
        from . import admission, sealed

        first = owned[0]
        member = first.dataset, first.model, first.training_seed
        root = j.base.parents[1]
        for p in (admission.decision_path(root, member), sealed._name(j, member)):
            stamps[p] = _stamp(p)
    files, folders = {}, []
    for u in owned:
        folder = j.folder(u)
        stamps[folder] = _stamp(folder)
        if stamps[folder] is None:
            continue
        folders.append(folder.name)
        ledger = folder / "attempts.jsonl"
        stamps[ledger] = _stamp(ledger)
        for path in sorted(folder.glob("*.group")):
            stamps[path] = _stamp(path)
            files[str(path.relative_to(j.base))] = verification._stat(j, path)
        # A partial child or suffix must have no live writer. The final gate
        # also holds the controller lock and requires zero current ownership.
        for lock in folder.glob("*.lock"):
            with lock.open("rb") as f:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
    return stamps, seeds, files, folders


def _unchanged(snapshot):
    return all(_stamp(path) == stamp for path, stamp in snapshot.items())


def _send(out, data):
    out.write(struct.pack(">Q", len(data)))
    out.write(data)
    out.flush()
    return len(data) + 8


def _receive(stream, limit):
    header = stream.read(8)
    if len(header) != 8:
        raise EOFError("incomplete assessment")
    (size,) = struct.unpack(">Q", header)
    require(0 < size <= limit, "assessment frame size")
    data = stream.read(size)
    require(len(data) == size, "truncated assessment operand")
    return data


class _Packets(dict):
    """Stream groups on first use and retain only the last repeated base."""

    last = None

    def __init__(self, names, source, out, memory):
        super().__init__(dict.fromkeys(names))
        self.source, self.out, self.memory = source, out, memory
        self.consumed = {}

    def __getitem__(self, name):
        require(name in self, "foreign assessment file")
        fixed = dict.__getitem__(self, name)
        if fixed is not None:
            return fixed
        if self.last is not None and self.last[0] == name:
            return self.last[1]
        _send(self.out, encode({"read": name}))
        data = _receive(self.source, self.memory // 2)
        pin = sha256(memoryview(data)[32:]).digest()
        require(
            len(data) > 32
            and data[:32] == pin
            and self.consumed.setdefault(name, pin.hex()) == pin.hex(),
            "changed assessment packet",
        )
        self.last = name, data
        return data


def _pack(review):
    from .outcomes import validate

    return {
        "admissions": review.admissions,
        "tables": review.tables,
        "fragments": review.fragments,
        "status": review.status,
        "observations": {k: list(v.items()) for k, v in review.observations.items()},
        "imports": review.imports,
        "mapping": review.mapping,
        "bindings": review.bindings,
        "errors": review.errors,
        "evidence": review.evidence,
        "diagnosis": review.diagnosis,
        "post": {u.key: [validate(r) for r in rows] for u, rows in review.post.items()},
    }


def _serve(source, out):
    """One forced command. Authentication credentials never enter this process."""
    config = json.loads(_receive(source, 4096))
    cpu, memory = config["cpu"], config["memory"]
    require(
        host._boot() == config["boot"]
        and _core(cpu) == config["core"]
        and all(os.environ.get(k) == v for k, v in host._ENV.items())
        and len(os.listdir("/proc/self/task")) == 1
        and budget.code() == config["code"]
        and scan.qualification() == config["scanner"]
        and time_ns() < config["until_ns"],
        "assessment placement mismatch",
    )
    signal.setitimer(
        signal.ITIMER_REAL, max(1e-6, (config["until_ns"] - time_ns()) / 1e9)
    )
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    verification._sandbox(cpu, memory, ())
    require(os.sched_getaffinity(0) == {cpu}, "assessment affinity")
    _send(out, encode({"ready": digest(config)}))
    meta = json.loads(_receive(source, memory // 4))
    fields(meta, session=digest(config))
    member = meta["task"]["member"]
    blocks = {}
    for key in meta["blocks"]:
        body = _receive(source, memory // 2)
        require(sha256(body).hexdigest() == key, "changed assessment operands")
        blocks[key] = body
    worker = verification._decoder(meta, blocks)
    del blocks
    owned = [u for u in worker.units.values() if u.member == member]
    require([u.key for u in owned] == meta["units"], "incomplete member graph")
    packets = _Packets(meta["groups"], source, out, memory)
    packets.update(dict.fromkeys(meta["folders"]))
    current = getattr(worker.journal, "current", worker.journal)
    packets.update(current.base.files)
    current.base.files = packets
    if worker.original:
        worker.journal.previous.base.files = packets
    result = publication._Review(bindings={})
    started = monotonic_ns()
    read_start = time_ns()
    publication._review_member(worker, owned, result)
    read_end = time_ns()
    receipt = {
        "binding": digest([digest(meta), packets.consumed]),
        "read_start_ns": read_start,
        "read_end_ns": read_end,
        "member": member,
        "result": _pack(result),
        "elapsed_ns": monotonic_ns() - started,
        "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }
    _send(out, encode(receipt))


if __name__ == "__main__":
    _serve(sys.stdin.buffer, sys.stdout.buffer)


def stage(root, member):
    """Prepare a projection for a completed member, never a reusable final read."""
    from . import campaign, sealed
    from .fleet import graph

    start = monotonic_ns()
    clock = campaign.require_clock(root)
    journal = Journal(root, "production")
    jobs = {
        k
        for k, t in graph.compile_plan().items()
        if not t["exclusive"] and t["member"] == member
    }
    path = root / "fleet/control.sqlite"
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        completed = {
            k for (k,) in db.execute("select id from tasks where state='accepted'")
        }
    require(jobs and jobs <= completed, "unfinished assessment member")
    ds, model, seed = member.split("/")
    case = sealed.open_case(root, (ds, model, int(seed)))
    body = verification._physical_projection(SimpleNamespace(case=case))
    key = _projection_key(case, clock)
    dest = journal.base / "assessment-inputs" / key
    payload = journal.sign(key.encode() + body) + body
    if not dest.exists():
        atomic(dest, payload, new=True)
    require(dest.read_bytes() == payload, "changed staged projection")
    return {
        "projection": key,
        "bytes": len(payload),
        "elapsed_ns": monotonic_ns() - start,
    }


def _projection_key(case, clock):
    return digest(["assessment-projection", case.key, clock, budget.code()])


def _inputs(journal, owned, worker, contract, session):
    member = owned[0].member
    if journal.namespace == "production":
        require(
            contract["admissions"][member] == worker.case.key,
            "changed assessment admission",
        )
    snapshot, seeds, files, folders = _snapshot(journal, owned, worker)
    blocks = {}

    def add(raw):
        key = sha256(raw).hexdigest()
        blocks[key] = raw
        return key

    staged = False
    if journal.namespace == "production":
        key = _projection_key(worker.case, contract["clock"])
        path = journal.base / "assessment-inputs" / key
        if path.exists():
            import hmac

            data = path.read_bytes()
            require(
                hmac.compare_digest(journal.sign(key.encode() + data[32:]), data[:32]),
                "changed staged admission",
            )
            projection = add(data[32:])
            staged = True
    if not staged:
        projection = add(verification._physical_projection(worker))
    originals = getattr(worker, "original", {})
    proofs = {k: worker.transition["bridge"]["records"][k] for k in originals}
    histories = {u.key: add(encode(journal.attempts(u))) for u in owned}
    if originals:
        histories["continuation"] = add(encode(contract["transition"]))
    payload = {}
    for pin in seeds:
        name = "immutable/" + pin
        stamp = verification._stat(journal, journal.base / name)
        if stamp:
            raw = verification._copy(SimpleNamespace(journal=journal), [(name, stamp)])
            payload[name] = add(raw[name])
    meta = {
        "session": digest(session),
        "task": {"member": member},
        "namespace": journal.namespace,
        "version": worker.version,
        "ledger": contract["ledger"],
        "placement": contract["placement"],
        "implementation": contract["code"],
        "transition": contract["transition"],
        "snapshot": digest(
            {
                str(k.relative_to(journal.base.parents[1])): v
                for k, v in snapshot.items()
            }
        ),
        "projection": projection,
        "admission": worker.case.key,
        "units": [u.key for u in owned],
        "files": payload,
        "groups": list(files),
        "folders": folders,
        "histories": histories,
        "original": originals,
        "records": proofs,
        "blocks": list(blocks),
        "staged": staged,
    }
    return meta, blocks, snapshot, files


def _read_member(spec, contract, worker, journal, owned):
    """Use a fresh noninteractive process. An incomplete frame is a failed read."""
    start = monotonic_ns()
    session = {k: spec[k] for k in ("boot", "cpu", "core", "memory", "until_ns")}
    session.update(
        code=contract["code"], scanner=scan.qualification(), nonce=secrets.token_hex(24)
    )
    meta, blocks, snapshot, files = _inputs(journal, owned, worker, contract, session)
    transport_started = monotonic_ns()
    env = host._ENV | {
        k: os.environ[k]
        for k in ("PATH", "PYTHONPATH", "AAI_SCAN_MANIFEST", "AAI_SCAN_SHA256")
        if k in os.environ
    }
    argv = spec.get("command", [sys.executable, "-B", "-m", "aai.assessment"])
    expiry = spec["until_ns"]
    require(expiry > time_ns(), "expired assessment reader")
    with subprocess.Popen(
        argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, close_fds=True
    ) as proc:
        timer = threading.Timer(max(0, (expiry - time_ns()) / 1e9), proc.kill)
        timer.start()
        try:
            sent = _send(proc.stdin, encode(session))
            ready = _receive(proc.stdout, 4096)
            received = len(ready) + 8
            fields(json.loads(ready), ready=digest(session))
            ready_at = monotonic_ns()
            sent += _send(proc.stdin, encode(meta))
            for body in blocks.values():
                sent += _send(proc.stdin, body)
            consumed = {}
            inputs_at = monotonic_ns()
            io_ns = 0
            owner = SimpleNamespace(journal=journal)
            while True:
                raw = _receive(proc.stdout, spec["memory"] // 2)
                received += len(raw) + 8
                packet = json.loads(raw)
                if "read" not in packet:
                    break
                key = packet["read"]
                require(key in files, "unregistered assessment dependency")
                mark = monotonic_ns()
                body = verification._copy(owner, [(key, files[key])])[key]
                consumed[key] = body[:32].hex()
                sent += _send(proc.stdin, body)
                io_ns += monotonic_ns() - mark
            proc.stdin.close()
            require(proc.wait() == 0 and time_ns() < expiry, "failed assessment reader")
        finally:
            timer.cancel()
            if proc.poll() is None:
                proc.kill()
    binding = digest([digest(meta), consumed])
    fields(packet, member=owned[0].member, binding=binding)
    result = packet["result"]
    fields(result, admissions={owned[0].member: worker.case.key})
    require(
        set(result["status"])
        == {u.key for u in owned if digest(u.key) in meta["folders"]}
        and all(
            consumed[f"{digest(k)}/{i}.group"] == pin
            for k, rows in result["observations"].items()
            for i, pin in rows
        ),
        "incomplete or changed member read",
    )
    metrics = {
        "reader": spec["name"],
        "read_start_ns": packet["read_start_ns"],
        "read_end_ns": packet["read_end_ns"],
        "binding": binding,
        "staged": meta["staged"],
        "result": sha256(raw).hexdigest(),
        "started_ns": start,
        "ended_ns": monotonic_ns(),
        "prepare_ns": transport_started - start,
        "startup_ns": ready_at - transport_started,
        "send_ns": inputs_at - ready_at,
        "packet_io_ns": io_ns,
        "elapsed_ns": monotonic_ns() - start,
        "read_ns": packet["elapsed_ns"],
        "peak_kib": packet["peak_kib"],
        "sent_bytes": sent,
        "received_bytes": received,
    }
    return result, snapshot, metrics


def _merge(review, owned, row, namespace):
    member = owned[0].member
    keys = {u.key for u in owned}
    require(
        set(row["admissions"]) == {member}
        and member not in review.admitted
        and not row["tables"].keys() & row["fragments"].keys()
        and row["tables"].keys()
        == row["observations"].keys()
        == row["bindings"].keys(),
        "foreign or incomplete assessment",
    )
    for k in ("tables", "fragments", "evidence", "imports", "status", "post"):
        require(row[k].keys() <= keys, "foreign member record")
    for k, p in row["mapping"].items():
        require(review.mapping.setdefault(k, p) == p, "shared assignment")
    review.admitted.add(member)
    review.admissions.update(row["admissions"])
    for k in ("tables", "fragments", "evidence", "imports", "status", "errors"):
        getattr(review, k).update(row[k])
    review.withheld.update(row["errors"])
    for k, rows in row["observations"].items():
        pins = dict(rows)
        require(
            len(pins) == len(rows) == row["status"][k]["verified"]
            and row["tables"][k]["seal"]
            == digest([k, namespace, row["bindings"][k], sorted(pins.items())]),
            "invalid assessment seal",
        )
        review.observations[k] = pins
        review.verified.add(k)
    if row["diagnosis"] is not None:
        require(
            review.diagnosis is None and member == "mooc/M1/27611",
            "duplicate recovery witness",
        )
        review.diagnosis = row["diagnosis"]
    for u in owned:
        t = row["tables"].get(u.key) or row["fragments"].get(u.key)
        if t and t.get("groups") and u.family in ("original", "isolated", "dense"):
            operands = row["post"][u.key]
            for group, operand in zip(t["groups"], operands, strict=True):
                fields(
                    operand,
                    **{
                        k: group[k]
                        for k in (
                            "group",
                            "offered",
                            "eligible",
                            "affected",
                            "nodes",
                            "incidence_only",
                            "other",
                            "overlap",
                            "weight",
                            "delta_sum",
                        )
                    },
                    phase="post",
                    dataset=u.dataset,
                    model=u.model,
                    training_seed=u.training_seed,
                    arrival_seed=u.arrival_seed,
                    regime=u.regime,
                    schedule=u.schedule,
                )
            review.post[u] = operands


def _projection(study, root, j, first, transition):
    if j.namespace == "development":
        from .campaign import worker

        return worker(study, root, first, True)
    from .sealed import open_case

    ident = first.dataset, first.model, first.training_seed
    return continuation.reader(
        root, study, open_case(root, ident), j, readonly=True, doc=transition
    )


def reduce_members(study, root, roster, journal, transition, contract):
    from .plan import positions

    started = monotonic_ns()
    specs = contract["readers"]
    ready = iter(
        sorted(
            roster,
            key=lambda m: (
                -contract.get("weights", {}).get(m, 0),
                -sum(
                    len(positions(study, u))
                    * study.spec["streams"][u.dataset]["through_event"]
                    for u in roster[m]
                ),
                m,
            ),
        )
    )
    pending = {}
    lock = threading.Lock()
    # Concurrent lru_cache misses would deserialize the same source database
    # once per reader. Share the owner's physical projection across the wave.
    opening = threading.Lock()

    def run(spec):
        results = {}
        outages = 0
        while True:
            with lock:
                name = next(ready, None)
            if name is None:
                return results
            owned = roster[name]
            try:
                at = monotonic_ns()
                with opening:
                    worker = _projection(study, root, journal, owned[0], transition)
                opened = monotonic_ns()
                result = _read_member(spec, contract, worker, journal, owned)
                result[2]["admission_ns"] = opened - at
                del worker
                outages = 0
            except (*publication._INVALID, EOFError, subprocess.SubprocessError) as exc:
                result = (
                    None,
                    {},
                    {
                        "reader": spec["name"],
                        "failure": type(exc).__name__,
                        "detail": str(exc)[:160],
                    },
                )
                results[name] = result
                # Preserve the failed member for an independent owner read.
                # A single broken pipe need not retire an otherwise available
                # position. The next session uses a fresh process and nonce.
                if isinstance(
                    exc, (EOFError, ConnectionError, subprocess.SubprocessError)
                ):
                    outages += 1
                    if outages < 2 and time_ns() < spec["until_ns"]:
                        continue
                return results
            results[name] = result

    previous = os.sched_getaffinity(0)
    local = {s["core"] for s in specs if "command" not in s}
    try:
        if local and journal.namespace == "production":
            owner = {i for i in previous if _core(i) not in local}
            require(owner, "no separate assessment owner core")
            os.sched_setaffinity(0, owner)
        with ThreadPoolExecutor(max_workers=len(specs)) as pool:
            for fut in as_completed([pool.submit(run, s) for s in specs]):
                pending.update(fut.result())
    finally:
        if local and journal.namespace == "production":
            os.sched_setaffinity(0, previous)
    merge_start = monotonic_ns()
    audit = {}
    review = publication._Review()
    for member, owned in roster.items():
        row, stamps, metrics = pending.pop(
            member, (None, {}, {"failure": "pool unavailable"})
        )
        if (
            row is not None
            and _unchanged(stamps)
            and all(
                k not in review.mapping or review.mapping[k] == p
                for k, p in row["mapping"].items()
            )
        ):
            _merge(review, owned, row, journal.namespace)
        else:
            metrics["fallback"] = True
            begin = monotonic_ns()
            if journal.namespace == "production":
                require(
                    _ledger(root, contract["code"]) == contract["ledger"]
                    and approved(root, contract["clock"])["placement"]
                    == contract["placement"],
                    "assessment scope changed before fallback",
                )
            publication._review_one(
                study, root, journal, owned, transition, review, False
            )
            if journal.namespace == "production":
                require(
                    review.admissions.get(member) == contract["admissions"][member],
                    "assessment admission changed during fallback",
                )
            metrics["serial_ns"] = monotonic_ns() - begin
        audit[member] = metrics
    require(not pending, "unexpected member read")
    return review, {
        "ledger": contract["ledger"],
        "placement": contract["placement"],
        "members": audit,
        "elapsed_ns": monotonic_ns() - started,
        "merge_ns": monotonic_ns() - merge_start,
        "owner_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }
