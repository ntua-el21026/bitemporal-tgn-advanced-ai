"""One durable N03 inbox in the primary journal, independent of lane lifetime."""

import hmac
import json
import os
import select
from hashlib import sha256
from pathlib import Path
from time import monotonic_ns, time_ns

from ..design import require
from ..journal import Journal, encode, sync_directory
from ..lineage import digest
from . import storage, transport
from .verification import Channel, ReadCapacity, _core, _dependencies, _stat, _units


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


def _identity(c, row, g, *, snapshot=None, authenticated=None):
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
    stamps, history = _dependencies(c, g, authenticated=authenticated)
    key = _stat(c.journal, c.journal.base / "authority.key")
    if snapshot is not None:
        previous = None
        if g.get("accepted_prefix"):
            previous = c.db.execute(
                """select token from attempts where id=? and generation=?
                   and status='continued' and ended is not null""",
                (row["id"], g["generation"] - 1),
            ).fetchone()
        snapshot.extend(
            (stamps, history, key, digest(keys), previous[0] if previous else None)
        )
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
    pool = getattr(c, "readback", None)
    if count >= terms["depth"] or (pool and pool.overloaded(c, g, count)):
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
        held + demand > terms["bytes"]
        or demand
        > (
            pool.available_bytes()
            if pool is not None
            else min(terms["memory"], _memory())
        )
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


def _positions(c):
    from ..recovery.host import _boot

    terms = c.standing["capture"]
    positions = {}
    cores = set()
    cpus = terms.get("reader_cpus", [])
    if "reader_cpu" in terms:
        cpus = [terms["reader_cpu"]]
    if cpus:
        used = {_core(cpu) for cpu in os.sched_getaffinity(0)}
        for cpu in cpus:
            core = _core(cpu)
            require(
                core not in used and core not in cores,
                "reader and writer physical core overlap",
            )
            cores.add(core)
            name = f"local/{cpu}"
            positions[name] = {
                "name": name,
                "cpu": cpu,
                "boot": _boot(),
                "memory": terms.get("reader_memory", terms["memory"] // len(cpus)),
                "profiles": terms.get("reader_profiles"),
                "members": terms.get("reader_members"),
            }
    for spec in terms.get("readers", []):
        name = spec["name"]
        require(name not in positions and spec["boot"] != _boot(), "reader collision")
        positions[name] = spec
    return positions


class _Readers:
    """Only immutable inputs can survive a read. SQLite owns the durable queue."""

    def __init__(self, c):
        self.positions = _positions(c)
        self.binding = c.standing["capture"].copy()
        self.writer = os.sched_getaffinity(0)
        self.active = {}
        self.idle = {}
        self.retry = {}
        self.failures = {}
        self.assignment = None
        self.blocked = set()
        self.detached_only = False
        self.service = {}
        self.prices = {}
        self.epoll = select.epoll()
        self.fd = self.epoll.fileno()

    def __bool__(self):
        return bool(self.active or self.idle)

    def close(self):
        for ch in [*self.active.values(), *self.idle.values()]:
            ch.close()
        self.active.clear()
        self.idle.clear()
        self.epoll.close()

    def available(self, c, grant):
        now = time_ns()
        for name, spec in self.positions.items():
            if (not c.dev and spec["boot"] == grant["boot"]) or (
                "host_id" in spec
                and spec["host_id"] == c.slots[grant["lane"]]["host_id"]
            ):
                continue
            if any(
                spec.get(scope) is not None and grant["task"][field] not in spec[scope]
                for scope, field in (("profiles", "profile"), ("members", "member"))
            ):
                continue
            if (
                "until_ns" in spec
                and transport.deadline(grant) > spec["until_ns"]
                or self.retry.get(name, 0) > now
            ):
                continue
            yield name

    def overloaded(self, c, grant, count):
        # Pace only early intake using observed wall service (including wire
        # and controller contention). Never suppress a due collection.
        now = time_ns()
        eligible = set(self.available(c, grant))
        busy = {ch.spec["name"] for ch in self.active.values()}
        if (
            now >= grant["stop"]
            or not eligible
            or eligible - busy
            or eligible - self.service.keys()
        ):
            return False
        waiting = max(count - len(busy), 0)
        delay = (1 + waiting // len(eligible)) * min(self.service[n] for n in eligible)
        return now + delay >= transport.deadline(grant)

    def drop(self, c, ch, reason, *, isolation=False, retry=True):
        token, name = ch.token, ch.spec["name"]
        self.active.pop(token, None)
        self.idle.pop(name, None)
        ch.close()
        if isolation:
            self.positions.pop(name, None)
        elif retry:
            self.retry[name] = time_ns() + 1_000_000_000
        if token is not None:
            if retry:
                self.failures.setdefault(token, set()).add(name)
            with c.db:
                c.log(
                    "verification lost",
                    token=token,
                    reader=name,
                    reason=reason,
                    submission=ch.submission,
                    isolation=isolation,
                    elapsed_ns=monotonic_ns() - ch.submitted,
                    sent_bytes=ch.sent,
                    received_bytes=ch.received,
                    status=ch.child.returncode,
                )

    def available_bytes(self):
        # A channel must retain its full reservation through the response,
        # even after its pipe has drained. Idle channels still hold bytes.
        active = sum(ch.reserved for ch in self.active.values())
        cached = sum(
            sum(ch.cache.values()) + getattr(ch, "proof_bytes", 0)
            for ch in self.idle.values()
        )
        return min(_memory(), self.binding["memory"] - active - cached)

    def start(self, c, spec, grant, scope, reader, rejected, parents, snapshot):
        name = spec["name"]
        ch = self.idle.pop(name, None)
        if ch is not None and ch.child.poll() is not None:
            ch.close()
            ch = None
        start = monotonic_ns()
        try:
            if ch is None:
                ch = Channel(self.epoll, spec, c.version)
            end = transport.deadline(grant)
            estimate, _ = _estimate(self, c, grant, name, ch)
            ch.submit(
                c,
                grant,
                scope,
                reader,
                rejected,
                parents,
                snapshot,
                min(end, time_ns() + end - grant["stop"]),
                available=self.available_bytes(),
            )
            ch.response = None
            self.active[ch.token] = ch
            with c.db:
                ch.submission = c.log(
                    "verification submitted",
                    token=ch.token,
                    reader=name,
                    core=spec["cpu"],
                    boot=spec["boot"],
                    scope=scope,
                    binding=ch.binding,
                    writer_ns=monotonic_ns() - start,
                    input_bytes=ch.inputs,
                    reserved_bytes=ch.reserved,
                    queued_bytes=ch.held,
                    reused_bytes=ch.reused,
                    concurrent=len(self.active),
                    remote="command" in spec,
                    predicted_ns=estimate or None,
                    predicted_margin_ns=end - time_ns() - estimate
                    if estimate
                    else None,
                )
        except BaseException:
            self.active.pop(grant["token"], None)
            if ch is not None:
                ch.close()
            raise


def shutdown(c):
    pool = getattr(c, "readback", None)
    if pool is not None:
        pool.close()
        c.readback = None


def supervise(c):
    pool = getattr(c, "readback", None)
    if pool is None:
        return
    if not c.dev and pool.active:
        from . import standing

        try:
            c.configure()
            standing.current(c, time_ns())
        except (ValueError, KeyError, TypeError, OSError):
            shutdown(c)
            raise
    if (
        not c.standing
        or c.standing["capture"] != pool.binding
        or os.sched_getaffinity(0) != pool.writer
    ):
        shutdown(c)
        return
    now = time_ns()
    for ch in list(pool.idle.values()):
        if ch.child.poll() is not None or now >= ch.spec.get("until_ns", now + 1):
            pool.drop(c, ch, "idle timeout", retry=False)
    for token, ch in list(pool.active.items()):
        if not c.db.execute(
            """select 1 from attempts a join tasks t using(id,generation)
               where a.token=? and a.status='captured' and a.ended is null
               and t.state='active'""",
            (token,),
        ).fetchone():
            pool.drop(c, ch, "superseded", retry=False)
        elif now >= ch.until:
            pool.drop(c, ch, "reader deadline")
        elif ch.response is None:
            try:
                ch.response = ch.poll()
                if ch.response is not None:
                    ch.completed = monotonic_ns()
            except PermissionError as exc:
                pool.drop(c, ch, str(exc), isolation=True)
            except (ValueError, KeyError, TypeError):
                pool.drop(c, ch, "invalid reader response", isolation=True)
            except OSError:
                pool.drop(c, ch, "reader disconnected")


def _pool(c):
    pool = getattr(c, "readback", None)
    if pool is not None and (
        pool.binding != c.standing["capture"] or pool.writer != os.sched_getaffinity(0)
    ):
        shutdown(c)
        pool = None
    if pool is None:
        pool = c.readback = _Readers(c)
    return pool


def _claims(answer, expected, groups, rejected):
    def positions(mapping):
        require(
            type(mapping) is dict and all(k == str(int(k)) for k in mapping),
            "invalid reader positions",
        )
        return {int(k): value for k, value in mapping.items()}

    output, failed = positions(answer["output"]), positions(answer["failed"])
    require(
        output.keys().isdisjoint(failed)
        and output.keys() | failed.keys() <= set(groups)
        and output == {i: pin for i, pin in expected.items() if i not in failed}
        and all(type(value) is str for value in failed.values())
        and all(failed.get(int(k)) == v for k, v in rejected.items()),
        "invalid reader claims",
    )
    return output, failed


def _affinity(g):
    t = g.get("task", {})
    return (g.get("standing"), g["admission"], t.get("unit"), t.get("profile"))


def _geometry(c, grant):
    """Charge the full ancestor closure once and the cumulative target length."""
    task = grant.get("task", {})
    group_count = len(task.get("groups", ()))
    prefix = grant.get("accepted_prefix") or 0
    target = min(group_count, prefix + (grant.get("chunk") or group_count))
    ancestors = 0
    seen = set()
    todo = list(task.get("parents", ()))
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            parent = c.graph[key]
            ancestors += len(parent["groups"])
            todo.extend(parent["parents"])
    cohort = (
        grant.get("runtime"),
        task.get("member", "").rsplit("/", 1)[0],
        task.get("family"),
    )
    return cohort, ancestors, target


def _shape(c, grant):
    from .readback_cache import route_keys

    return _geometry(c, grant), route_keys(grant.get("task", {}))


def _estimate(pool, c, grant, name, channel, shape=None):
    """Observed reader cost and retained work. Never use a hint as a verdict."""
    (cohort, parents, target), (parent, trajectory) = shape or _shape(c, grant)
    receipts = getattr(channel, "commitments", {})
    saved = 0
    if parent in receipts and (
        parent != "isolated" or receipts[parent] == _affinity(grant)
    ):
        saved += parents
    prefix = grant.get("accepted_prefix")
    if prefix and receipts.get(trajectory) == (grant["generation"], prefix):
        saved += prefix - 1  # re-open the last authenticated packet
    prices = getattr(pool, "prices", {})
    rate = prices.get((cohort, name), prices.get((cohort, None)))
    if not rate:
        return pool.service.get(name, 0), saved
    cpu, transfer = rate
    return cpu * max(1, parents + target - saved) + transfer, saved


def _observe(pool, c, grant, ch, output, elapsed):
    from .readback_cache import route_keys

    answer = ch.response
    info = answer["reconstruction"]
    for key in info["removed"]:
        ch.commitments.pop(key, None)
    parent, trajectory = route_keys(grant["task"])
    if info["parent_retained"]:
        ch.commitments[parent] = _affinity(grant) if parent == "isolated" else True
    if info["prefix_retained"]:
        ch.commitments[trajectory] = grant["generation"] + 1, len(output)
    if len(ch.commitments) > 256:
        ch.commitments.clear()
    cohort, ancestors, _ = _geometry(c, grant)
    prefix = info["prefix_groups"]
    groups = len(output) + ancestors - info["parent_groups"] - max(0, prefix - 1)
    if groups > 0:
        rate = answer["elapsed_ns"] // groups, max(0, elapsed - answer["elapsed_ns"])
        for name in (ch.spec["name"], None):
            key = cohort, name
            prev = pool.prices.get(key, rate)
            pool.prices[key] = tuple((3 * a + b) // 4 for a, b in zip(prev, rate))


def _matching(pool, c, grants):
    """Match free processes only. Earlier deadlines retain priority on contention."""
    now = time_ns()
    busy = {ch.spec["name"] for ch in pool.active.values()}
    edges = {}
    for token, g in grants.items():
        edges[token] = [
            name
            for name in pool.available(c, g)
            if name not in busy
            and name not in pool.failures.get(token, ())
            and (token, name) not in pool.blocked
        ]
    # A queue restricted to a subset of several readers can also starve.
    # Never hold a free reader for a later hit or evict an urgent assignment
    # onto a route predicted to miss its deadline.
    demand = {}
    costs = {}
    for token, names in edges.items():
        if not names:
            continue
        shape = _shape(c, grants[token])
        for name in names:
            demand[name] = demand.get(name, 0) + 1 / len(names)
            costs[token, name] = _estimate(
                pool, c, grants[token], name, pool.idle.get(name), shape
            )
    for token, g in grants.items():
        deadline = transport.deadline(g)
        edges[token].sort(
            key=lambda name: (
                now + costs[token, name][0] >= deadline,
                demand[name],
                costs[token, name][0],
                -costs[token, name][1],
                getattr(pool.idle.get(name), "affinity", None) != _affinity(g),
                name not in pool.idle
                or ("projection", g["admission"]) not in pool.idle[name].index,
                name,
            )
        )
    owners = {}

    def augment(token, visited, current=None):
        due = transport.deadline(grants[token])
        for name in sorted(
            edges[token],
            key=lambda n: (now + costs[token, n][0] >= due, n in owners),
        ):
            if name in visited:
                continue
            if (
                current is not None
                and now + costs[token, current][0] < due <= now + costs[token, name][0]
            ):
                continue
            visited.add(name)
            if name not in owners or augment(owners[name], visited, name):
                owners[name] = token
                return True
        return False

    def urgency(token):
        g = grants[token]
        service = min((costs[token, n][0] for n in edges[token]), default=0)
        return transport.deadline(g) - service, transport.deadline(g), len(edges[token])

    for token in sorted(grants, key=urgency):
        augment(token, set())
    return {token: name for name, token in owners.items()}


def verify(c, row, g):
    start = monotonic_ns()
    token = row["token"]
    if not c.dev:
        from . import standing

        c.configure()
        standing.check(c, g, time_ns(), collecting=True)
    pool = _pool(c)
    ch = pool.active.get(token)
    if ch is not None and ch.response is None:
        return None
    if ch is None:
        rejected_names = pool.failures.get(token, ())
        candidates = [
            name for name in pool.available(c, g) if name not in rejected_names
        ]
        busy = {active.spec["name"] for active in pool.active.values()}
        free = [name for name in candidates if name not in busy]
        if pool.assignment is not None:
            chosen = pool.assignment.get(token)
            if chosen is not None:
                if chosen not in free:
                    return None
                free = [chosen]
            elif free:
                return None
        if not free and (candidates or pool.detached_only):
            return None
    body, mac = c.db.execute(
        "select body,mac from captures where token=?", (token,)
    ).fetchone()
    require(hmac.compare_digest(mac, c.journal.sign(body)), "unverified capture")
    prior = json.loads(body)
    snapshot, authenticated = [], {}
    scope, parents = _identity(
        c, row, g, snapshot=snapshot, authenticated=authenticated
    )
    require(scope == prior["scope"], "captured inputs changed")
    metrics = {}
    if ch is not None:
        answer = ch.response
        if ch.until <= time_ns() or ch.spec["name"] not in pool.available(c, g):
            pool.drop(c, ch, "expired reader authority")
            return None
        try:
            require(
                scope == ch.scope and answer["binding"] == ch.binding,
                "stale read-only result",
            )
            output, failed = _claims(
                answer, ch.expected, g["task"]["groups"], prior["rejected"]
            )
        except (ValueError, KeyError, TypeError):
            # A corrupt reader is a transport incident. Preserve the actual
            # attempt and all authenticated negatives for a fresh read.
            pool.drop(c, ch, "invalid reader claims", isolation=True)
            return None
        result = prior["installed"], output, failed
        elapsed = ch.completed - ch.submitted
        name = ch.spec["name"]
        previous = pool.service.get(name, elapsed)
        pool.service[name] = (previous * 3 + elapsed) // 4
        metrics = {
            "reader": name,
            "submission": ch.submission,
            "binding": ch.binding,
            "pid": ch.ready,
            "core": ch.spec["cpu"],
            "boot": ch.spec["boot"],
            "reader_ns": answer["elapsed_ns"],
            "reconstruction": answer.get("reconstruction"),
            "reader_started_ns": answer["reader_started_ns"],
            "reader_ended_ns": answer["reader_ended_ns"],
            "receive_ns": answer["receive_ns"],
            "sent_bytes": ch.sent,
            "received_bytes": ch.received,
            "peak_kib": answer["peak_kib"],
            "reused_bytes": ch.reused,
            "writer_ns": monotonic_ns() - start,
        }
        if failed:
            ch.commitments.clear()
        else:
            _observe(pool, c, g, ch, output, elapsed)
        del pool.active[token]
        ch.token = None
        ch.response = None
        # A scheduling hint only. The reader still proves each dependency,
        # generation, and packet before permitting any reuse.
        ch.affinity = _affinity(g) if not failed else None
        pool.idle[name] = ch
    else:
        reader = c._reader(g["task"])
        require(reader.case.key == g["admission"], "changed capture admission")
        if not c.dev:
            from ..recovery.host import _boot
            from ..sealed import verify_sealed

            # Both read paths decode a sealed physical projection. Neither
            # may run a predictor or read back its own numerical production.
            verify_sealed(reader.case)
            require(_boot() != g["boot"], "producer cannot verify its own output")
        rejected = {int(k): v for k, v in prior["rejected"].items()}
        saturated = False
        for name in sorted(
            free,
            key=lambda n: (
                n not in pool.idle
                or ("projection", reader.case.key) not in pool.idle[n].index,
                pool.service.get(n, 0),
            ),
        ):
            spec = pool.positions[name]
            try:
                pool.start(c, spec, g, scope, reader, rejected, parents, snapshot)
                return None
            except ReadCapacity as exc:
                reason = str(exc)
                saturated = saturated or (
                    reason == "concurrent read limit" and bool(pool.active)
                )
            except OSError as exc:
                pool.retry[name] = time_ns() + 1_000_000_000
                reason = str(exc)
            with c.db:
                c.log("reader unavailable", token=token, reader=name, reason=reason)
            if pool.assignment is not None:
                pool.blocked.add((token, name))
                return None
        if pool.detached_only or saturated:
            return None
        # A disconnected transport or oversized snapshot cannot attest to
        # anything. Stream a fresh model-free read on the independent owner.
        metrics["fallback"] = (
            "no eligible detached reader" if not free else "detached read unavailable"
        )
        result = transport.verify_diagnostic(
            reader, g["task"], rejected, count=prior["installed"], expected=parents
        )
        elapsed = monotonic_ns() - start
    pool.failures.pop(token, None)
    age = max(0, time_ns() - prior["at"])
    with c.db:
        c.log(
            "verification",
            token=token,
            elapsed_ns=elapsed,
            detached=bool(ch),
            capture_ns=age,
            queue_ns=max(0, age - elapsed),
            **metrics,
        )

    def guard(current):
        return (
            _identity(c, current, g, authenticated=authenticated)[0] == scope
            and c.db.execute(
                "select 1 from captures where token=? and body=? and mac=?",
                (current["token"], body, mac),
            ).fetchone()
            is not None
        )

    return (*result, guard)


def transferring(c):
    """Yield to epoll before opening another synchronous cold delivery."""
    pool = getattr(c, "readback", None)
    return pool is not None and any(ch.pending for ch in pool.active.values())


def _pump(c, pool, pending, grants, stop):
    """Service ready pipes in short bursts between full mailbox reconciliations."""
    from .controller import _delivery_stop

    if not c.dev:
        stop = min(
            stop,
            c.standing.get("renewed_until", 0),
            c.standing["capacity"]["expires_ns"],
        )
    for row in pending:
        grant = grants[row["token"]]
        if row["next_ns"]:
            stop = min(stop, row["next_ns"])
        if row["status"] == "issued":
            stop = min(stop, row["expires"], grant["stop"])
        elif row["status"] == "transfer":
            stop = min(stop, _delivery_stop(grant))
        elif row["status"] == "publishing":
            stop = min(stop, grant["stop"])
    # The writer still checks authority and live generations on each wake.
    # Return on the first ready answer or channel loss. This never renews
    # a receipt, a process timeout, a lease, or the collection window.
    burst = monotonic_ns() + 10_000_000
    count = len(pool.active)
    while len(pool.active) == count and transferring(c):
        if any(ch.response is not None for ch in pool.active.values()):
            return
        stop = min(stop, *(ch.until for ch in pool.active.values()))
        left = min(burst - monotonic_ns(), stop - time_ns())
        if left <= 0 or not pool.epoll.poll(min(0.001, left / 1e9)):
            return
        supervise(c)


def drain(c):
    """Flush ready answers first. Keep other readers busy across durable captures."""
    pending = c._pending()
    if not pending:
        return
    pool = _pool(c)
    now = time_ns()
    # Reconciliation has already tried the due mailboxes. A worker stop
    # in the past cannot fence another owner's remaining collection time.
    grants = {r["token"]: json.loads(r["grant"]) for r in pending}
    stop = min(
        transport.deadline(g)
        if r["status"] == "captured" or now >= g["stop"]
        else g["stop"]
        for r in pending
        for g in (grants[r["token"]],)
    )
    rows = {
        row["token"]: row
        for row in pending
        if row["status"] == "captured" and (row["next_ns"] or 0) <= now
    }

    def handoff(token, *, detached=False):
        g = grants[token]
        at = time_ns()
        end = min(transport.deadline(g), at + transport.deadline(g) - g["stop"])
        pool.detached_only = detached or end > stop
        try:
            if at < stop:
                c._handoff(rows[token], min(end, stop))
        finally:
            pool.detached_only = False

    if transferring(c):
        _pump(c, pool, pending, grants, stop)
        if c.readback is not pool:
            return
    for token in sorted(rows, key=lambda t: transport.deadline(grants[t])):
        if token in pool.active:
            if pool.active[token].response is not None:
                handoff(token)
            del rows[token]
    pool.blocked.clear()
    # Admit a single matched edge, then recompute against actual reservations.
    # A rejected edge is considered at most once in this inventory pass.
    while rows and time_ns() < stop:
        plan = _matching(pool, c, {t: grants[t] for t in rows})
        if not plan:
            break
        token = min(plan, key=lambda t: transport.deadline(grants[t]))
        size = len(pool.blocked)
        pool.assignment = plan
        try:
            handoff(token, detached=True)
        finally:
            pool.assignment = None
        if len(pool.blocked) == size:
            del rows[token]
    # Stream at most one fallback after all viable detached placements.
    # Never occupy the writer on an early read while a channel needs it.
    if rows and not pool.active:
        token = min(rows, key=lambda t: transport.deadline(grants[t]))
        handoff(token)
