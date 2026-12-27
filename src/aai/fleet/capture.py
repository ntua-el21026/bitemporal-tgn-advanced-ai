"""One durable N03 inbox in the primary journal, independent of lane lifetime."""

import hmac
import json
import signal
from hashlib import sha256
from pathlib import Path
from time import monotonic_ns, time_ns

from ..design import require
from ..journal import Journal, encode, sync_directory
from ..lineage import digest
from . import storage, transport
from .verification import Readback, _dependencies, _stat, _units


def _memory():
    value = next(
        int(r.split()[1]) * 1024
        for r in Path("/proc/meminfo").read_text().splitlines()
        if r.startswith("MemAvailable:")
    )
    prefix = Path("/sys/fs/cgroup")
    cgroup = Path("/proc/self/cgroup").read_text()
    if cgroup.startswith("0::/"):
        group = prefix / cgroup.strip().split("::/")[1]
        if group.is_relative_to(prefix) and ".." not in group.parts:
            while group.is_relative_to(prefix):
                if (group / "memory.max").is_file():
                    limit = (group / "memory.max").read_text().strip()
                    if limit != "max":
                        value = min(
                            value,
                            int(limit) - int((group / "memory.current").read_text()),
                        )
                group = group.parent
    return max(0, value)


def _identity(c, row, g):
    from .controller import _placement

    c.configure()
    live = c._active(row)
    owner = c.slots[g["lane"]]
    require(
        live is not None
        and c.row()["mode"] in ("running", "drain")
        and c.row()["code"] == g["code"] == c.version
        and owner["runtime"] == g["runtime"]
        and g["namespace"] == c.ns
        and g["boot"] == owner["boot"]
        and _placement(owner) == g["placement"]
        and g["task"]["key"] == row["id"]
        and all(
            live[k] == row[k]
            for k in ("receipt", "grant", "generation", "beat", "expires", "status")
        )
        and all(row[k] == g[k] for k in ("generation", "token", "lane")),
        "stale capture owner",
    )
    parents = {}
    keys = []
    for unit in _units(c.units, g["task"]):
        if unit.key == g["task"]["unit"]:
            continue
        parent = c.db.execute(
            """select t.generation,a.token,a.output from tasks t join attempts a
                  using(id,generation) where t.id=? and t.state='accepted'
                  and a.status='accepted' and a.ended is not null""",
            (unit.key,),
        ).fetchone()
        require(parent is not None, "unaccepted dependency")
        generation, token, output = parent
        keys.append((unit.key, generation, token, sha256(output).hexdigest()))
        parents[unit.key] = output
    stamps, history = _dependencies(c, g)
    key = _stat(c.journal, c.journal.base / "authority.key")
    scope = digest(
        [
            digest(g),
            row["expires"],
            (row["beat"] or b"").hex(),
            sha256(row["receipt"]).hexdigest(),
            keys,
            stamps,
            {k: sha256(x).hexdigest() for k, x in history.items()},
            key,
        ]
    )
    return scope, parents


def stage(c, row, g, job, receipt):
    """Make independently authenticated primary copies before releasing the lane."""
    start = monotonic_ns()
    terms = c.standing["capture"]
    count, held = c.db.execute("""select count(*), coalesce(sum(size),0) from captures
                   join attempts using(token) where status='captured' and ended is null""").fetchone()
    if count >= terms["depth"]:
        return
    unit = c.units[g["task"]["unit"]]
    source = Journal(job, c.ns)

    # Bound new copies and the complete atomic history rewrite. Previously
    # installed parents and prefixes stay in their original allocation.
    def size(j, p):
        stamp = _stat(j, p)
        return stamp[-1] if stamp else 0

    history = sum(
        size(j, j.folder(unit) / "attempts.jsonl") for j in (source, c.journal)
    )
    files = receipt["frozen"]
    expected = {
        str(c.journal.path(unit, i).relative_to(c.journal.base))
        for i in g["task"]["groups"]
    }
    seed = "immutable/" + g["admission"]
    require(seed in files and files.keys() <= expected | {seed}, "out-of-scope return")
    missing = [
        size(source, source.base / k)
        for k in files
        if not (c.journal.base / k).exists()
    ]
    require(all(missing), "missing return object")
    demand = history + sum(missing)
    charge = g["charge"]["controller"]
    require(
        max([history, *missing]) <= charge["temporary"]
        and demand <= charge["retained"],
        "return exceeds signed storage",
    )
    # Leave existing disk-only captures intact under memory or space pressure.
    if (
        held + demand > min(terms["bytes"], terms["memory"], _memory())
        or storage.available(c.root) < terms["reserve"] + demand + charge["temporary"]
    ):
        raise OSError("capture backpressure")
    installed, rejected = transport.capture_diagnostic(
        job, g, c.ns, c.journal, unit, frozen=files
    )
    for folder in (
        c.journal.folder(unit),
        c.journal.base / "immutable",
        c.journal.base,
    ):
        if folder.is_dir():
            sync_directory(folder)
    with c.db:
        c.db.execute("begin immediate")
        scope, _ = _identity(c, row, g)
        body = encode(
            {
                "scope": scope,
                "installed": installed,
                "rejected": rejected,
                "at": time_ns(),
                "reserved": demand,
            }
        )
        c.db.execute(
            "insert into captures values(?,?,?,?)",
            (row["token"], demand, body, c.journal.sign(body)),
        )
        require(
            c.db.execute(
                """update attempts set status='captured'
                  where token=? and generation=? and status='publishing' and ended is null""",
                (row["token"], row["generation"]),
            ).rowcount
            == 1,
            "capture race",
        )
        c.log(
            "capture",
            token=row["token"],
            bytes=installed,
            depth=count + 1,
            held=held + demand,
            elapsed_ns=monotonic_ns() - start,
            **transport.traffic(),
        )


def shutdown(c):
    proc = getattr(c, "readback", None)
    if proc:
        proc.close()
        c.readback = None


def _discard(c, proc, reason):
    shutdown(c)
    c.reader_refused = True
    with c.db:
        c.log(
            "verification lost",
            token=proc.token,
            elapsed_ns=monotonic_ns() - proc.submitted,
            reason=reason,
            status=proc.status,
        )


def supervise(c):
    proc = getattr(c, "readback", None)
    if not proc:
        return
    if (
        time_ns() >= proc.until
        or not c.standing
        or c.standing["capture"].get("reader_cpu") != proc.cpu
        or not c.db.execute(
            """select 1 from attempts a join tasks t using(id,generation)
                              where a.token=? and a.status='captured' and a.ended is null
                              and t.state='active'""",
            (proc.token,),
        ).fetchone()
    ):
        _discard(c, proc, "expired or superseded")


def verify(c, row, g):
    proc = getattr(c, "readback", None)
    answer = None
    start = monotonic_ns()
    if proc and proc.token == row["token"]:
        previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        try:
            answer = proc.poll()
            if answer is None:
                return None
            if answer is False:
                _discard(c, proc, "unavailable isolated reader")
            else:
                start = proc.submitted
                c.readback = None
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous)
    elif proc and time_ns() < g["stop"]:
        return None
    body, mac = c.db.execute(
        "select body,mac from captures where token=?", (row["token"],)
    ).fetchone()
    require(hmac.compare_digest(mac, c.journal.sign(body)), "unverified capture")
    prior = json.loads(body)
    scope, parents = _identity(c, row, g)
    require(scope == prior["scope"], "captured inputs changed")
    if answer:
        require(proc.scope == scope, "stale read-only result")
        result = (prior["installed"], *answer)
    else:
        reader = c._reader(g["task"])
        require(reader.case.key == g["admission"], "changed capture admission")
        rejected = {int(k): v for k, v in prior["rejected"].items()}
        terms = c.standing["capture"]
        if (
            proc is None
            and not getattr(c, "reader_refused", False)
            and "reader_cpu" in terms
            and time_ns() < g["stop"]
            and (
                "reader_profiles" not in terms
                or g["task"]["profile"] in terms["reader_profiles"]
            )
        ):
            previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
            try:
                try:
                    c.readback = Readback.start(
                        terms["reader_cpu"],
                        terms["memory"],
                        g,
                        scope,
                        reader,
                        rejected,
                        parents,
                    )
                except (ValueError, OSError):
                    c.readback = None
                with c.db:
                    c.log(
                        "verification submitted"
                        if c.readback
                        else "reader unavailable",
                        token=row["token"],
                        core=terms["reader_cpu"],
                    )
                if c.readback:
                    return None
                c.reader_refused = True
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, previous)
        result = transport.verify_diagnostic(
            reader, g["task"], rejected, count=prior["installed"], expected=parents
        )
    with c.db:
        c.log(
            "verification",
            token=row["token"],
            elapsed_ns=monotonic_ns() - start,
            detached=bool(answer),
            queue_ns=max(0, time_ns() - prior["at"] - (monotonic_ns() - start)),
        )

    def guard(current):
        return (
            _identity(c, current, g)[0] == scope
            and c.db.execute(
                "select 1 from captures where token=? and body=? and mac=?",
                (current["token"], body, mac),
            ).fetchone()
            is not None
        )

    return (*result, guard)


def drain(c):
    """Refill a released lane first. Respect every earlier collection boundary."""
    pending = c._pending()
    if pending:
        now = time_ns()
        stop = min(json.loads(r["grant"])["stop"] for r in pending)
        proc = getattr(c, "readback", None)
        if proc:
            pending.sort(key=lambda r: r["token"] != proc.token)
        for row in pending:
            if row["status"] == "captured" and (row["next_ns"] or 0) <= now:
                g = json.loads(row["grant"])
                end = now + transport.deadline(g) - g["stop"]
                if end <= stop or proc and row["token"] == proc.token and now < stop:
                    c._handoff(row, min(end, stop))
                break
