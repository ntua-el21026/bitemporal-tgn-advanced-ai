"""Authenticated per-lane exchange. Only the controller opens the primary journal.

The operator mounts a dedicated, private, integrity- and confidentiality-protected
POSIX export on each lane. The SQLite database is local to the controller.
"""

import errno
import hmac
import json
import os
from contextlib import contextmanager
from contextvars import ContextVar
from hashlib import sha256
from pathlib import Path

from ..admission import decision_path
from ..design import read_design, require
from ..journal import Journal, atomic, encode, physical, pin, sync_directory
from ..lineage import fields, pins
from ..plan import plan
from ..readback import canonical
from ..recovery import acceptance, commands, host, inputs
from ..recovery.store import Store

_meters = ContextVar("transfer_meter", default=None)
_route = ContextVar("nfs_meter", default=None)
_primary = ContextVar("primary_writer", default=None)


@contextmanager
def primary_writer(root, bound, room):
    """One foreground publication. Charge actual writes before each atomic rename."""
    require(_primary.get() is None, "overlapping primary writes")
    used = 0

    def debit(path, size):
        nonlocal used
        require(path.is_relative_to(root), "unexpected primary write")
        if size > bound["temporary"] or used + size > bound["retained"]:
            raise RuntimeError("primary write exceeds signed storage")
        if used + size > room:
            raise OSError("primary publication backpressure")
        used += size

    token = _primary.set(debit)
    try:
        yield
    finally:
        _primary.reset(token)


def _debit(path, data):
    if (debit := _primary.get()) is not None:
        debit(path, len(data))


@contextmanager
def meter():
    """Envelope I/O only. No inference about network or filesystem caching."""
    counters = {
        "read_bytes": 0,
        "installed_bytes": 0,
        "reused_bytes": 0,
        "received_bytes": 0,
    }
    token = _meters.set(counters)
    try:
        yield counters
    finally:
        _meters.reset(token)


def _count(name, size):
    current = _meters.get()
    if current is not None:
        current[name] += size


def _rpc(path):
    """Linux per-mount RPC counts. Preserve unavailable counters as unknown."""
    try:
        active = operations = False
        sent = received = repeats = records = 0
        with open("/proc/self/mountstats", encoding="ascii") as lines:
            for line in lines:
                if line.startswith("device "):
                    if active:
                        break
                    active = f" mounted on {path} with fstype nfs" in line
                elif active and "per-op statistics" in line:
                    operations = True
                elif operations and ":" in line:
                    calls, transmissions, _, outgoing, incoming = map(
                        int, line.split(":", 1)[1].split()[:5]
                    )
                    repeats += max(0, transmissions - calls)
                    sent += outgoing
                    received += incoming
                    records += 1
        if records:
            return {
                "rpc_sent": sent,
                "rpc_received": received,
                "rpc_retransmissions": repeats,
            }
    except (OSError, ValueError):
        return None


def traffic():
    """Separate application payloads from observed RPC bytes, retries and billing."""
    edge = _route.get()
    stats = _meters.get()
    if edge and stats is not None:
        path, start = edge
        after = _rpc(path)
        if start and after and all(after[k] >= v for k, v in start.items()):
            stats.update({k: after[k] - v for k, v in start.items()})
    return dict(stats or {})


def _read(path):
    data = path.read_bytes()
    _count("read_bytes", len(data))
    return data


def _mount_id(fd):
    with open(f"/proc/self/fdinfo/{fd}", encoding="ascii") as info:
        for line in info:
            if line.startswith("mnt_id:"):
                return int(line.split()[1])
    raise OSError(errno.ENODEV, "missing mount identity")


@contextmanager
def mounted(path, namespace):
    """Pin an exact Linux mount, including bind mounts, for the entire I/O.

    Relative operations via procfs cannot fall through to a newly uncovered
    directory after a lazy unmount. Local development uses ordinary roots.
    """
    if namespace == "development":
        yield path
        return
    require(namespace == "production" and path.resolve() == path, "mount path")
    flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(path, flags)
    try:
        parent = os.open(path.parent, flags)
        try:
            if _mount_id(fd) == _mount_id(parent):
                raise OSError(errno.ENODEV, "dedicated mount unavailable", str(path))
        finally:
            os.close(parent)
        prefix = Path(f"/proc/self/fd/{fd}")
        if prefix.resolve() != path:
            raise OSError(errno.ESTALE, "changed mount")
        with pin(prefix, path):
            if _meters.get() is None:
                yield prefix
            else:
                token = _route.set((path, _rpc(path)))
                try:
                    yield prefix
                finally:
                    try:
                        traffic()
                    finally:
                        _route.reset(token)
    finally:
        os.close(fd)


def deadline(grant):
    if grant["namespace"] == "development":
        return grant.get("collect_until", grant["stop"] + 30_000_000_000)
    require(grant["collect_until"] > grant["stop"], "no publication reserve")
    return grant["collect_until"]


def _files(root):
    """Do not silently skip a directory on remote I/O failure."""
    if not root.exists():
        return
    if not root.is_dir():
        yield root
        return

    def fail(error):
        raise error

    for folder, dirs, names in os.walk(root, onerror=fail):
        for sub in dirs:
            require(not (Path(folder) / sub).is_symlink(), "linked directory")
        for name in names:
            yield Path(folder) / name


def send(path, secret, row, *, new=False):
    data = encode(row)
    atomic(path, hmac.digest(secret, data, "sha256") + data, new=new)


def receive(path, secret, *, timestamp=False):
    require(not path.is_symlink() and path.is_file(), "invalid handoff")
    with path.open("rb") as stream:
        raw = stream.read()
        stamp = os.fstat(stream.fileno())
    require(
        hmac.compare_digest(raw[:32], hmac.digest(secret, raw[32:], "sha256")),
        "handoff signature",
    )
    result = json.loads(raw[32:])
    if timestamp:
        # The write time can belong to a staging file before its atomic rename.
        result["written_ns"] = max(stamp.st_ctime_ns, stamp.st_mtime_ns)
    return result


def secure(path, base):
    require(
        path.resolve() == physical(path)
        and path.is_relative_to(base)
        and not path.is_symlink(),
        "unsafe handoff path",
    )
    return path


def put(path, data, *, staging=None):
    if path.exists():
        require(_read(path) == data, "conflicting durable object")
        sync_directory(path.parent)
        return 0
    _debit(path, data)
    atomic(path, data, new=True, staging=staging)
    _count("installed_bytes", len(data))
    return len(data)


def relay(source, target, relative):
    raw = _read(secure(source.base / relative, source.base))
    require(
        len(raw) > 32 and hmac.compare_digest(source.sign(raw[32:]), raw[:32]),
        "journal transfer",
    )
    return put(
        secure(target.base / relative, target.base), target.sign(raw[32:]) + raw[32:]
    )


def ledger(source, target, u, children=None, *, fence_ns=None):
    """Merge a job's own attempt lines once. Parallel children have independent tokens."""
    path = secure(target.folder(u) / "attempts.jsonl", target.base)
    secure(source.folder(u) / "attempts.jsonl", source.base)
    old = target.attempts(u)
    ids = {(r["attempt"], r["stage"]): r for r in old}
    size = 0
    lines = source.attempts(u)
    if children is not None:
        _count("received_bytes", sum(len(encode(r)) + 66 for r in lines))
    for row in lines:
        if children is not None and row["child"] not in children:
            continue
        if fence_ns and row["time_ns"] > fence_ns and row["stage"] != "failed":
            # Never claim commits beyond the last proved renewal. Preserve
            # the full attempt on the lane, including any late closure.
            continue
        key = (row["attempt"], row["stage"])
        if key in ids:
            require(row == ids[key], "attempt conflict")
            continue
        old.append(row)
        ids[key] = row
        size += len(encode(row)) + 66
    if size:
        data = bytearray()
        for row in old:
            line = encode(row)
            data.extend(target.sign(line).hex().encode() + b" " + line + b"\n")
        _debit(path, data)
        atomic(path, data)
        _count("installed_bytes", len(data))
    return size


def tree(source, target, prefix):
    """Re-envelope each raw N04 chunk independently without expanding the stream."""
    root = secure(source.base / prefix, source.base)
    size = 0
    for path in _files(root):
        secure(path, source.base)
        key = str(path.relative_to(source.base))
        source.verify_links(key)
        destination = secure(target.base / key, target.base)
        if destination.exists():
            target.verify_links(key)
        if key.startswith("qualifications/"):
            q = source.get(key)
            _count("read_bytes", path.stat().st_size)
            require(
                host.verify(source.root, q, source.namespace) == path.name,
                "host transfer",
            )
            body = {k: v for k, v in q.items() if k != "signature"}
            q["signature"] = target.journal.sign(canonical(body)).hex()
            if target.has(key):
                require(target.get(key) == q, "changed qualification")
            else:
                target.put(key, q)
                size += destination.stat().st_size
                _count("installed_bytes", destination.stat().st_size)
        else:
            data = source.get(key, binary=True)
            _count("read_bytes", len(data) + 32)
            size += put(
                destination, target._sign(key, data) + data, staging=target.staging(key)
            )
    return size


def qualification(root, lane, namespace, stratum):
    pins(stratum)
    return tree(
        Store(lane, namespace), Store(root, namespace), "qualifications/" + stratum
    )


def _link(cached, destination):
    if destination.exists():
        require(destination.samefile(cached), "conflicting cached object")
    else:
        os.link(cached, destination)


def _cached_group(source, target, path, cache):
    """Reuse a parent's signed, immutable packet only within one lane and admission.

    The writer authenticates the link and expands the scientific dependency in
    the job as usual. A corrupt cached packet must fail that read, never replace
    its origin. Hard links avoid a second payload transfer and disk allocation.
    """
    raw = _read(secure(path, source.base))
    body = memoryview(raw)[32:]
    require(
        len(raw) > 32 and hmac.compare_digest(source.sign(body), raw[:32]),
        "parent authentication",
    )
    directory = cache / "groups"
    cached = secure(directory / sha256(body).hexdigest(), cache)
    destination = secure(target.base / path.relative_to(source.base), target.base)
    count = 0
    if not cached.exists():
        count = put(cached, target.sign(body) + body)
    else:
        _count("reused_bytes", len(raw))
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _link(cached, destination)
    return count


def _cached_history(source, target, unit, cache):
    """Only accepted ancestors have a closed attempt file. Never link a writer."""
    secure(source.folder(unit) / "attempts.jsonl", source.base)
    rows = source.attempts(unit)
    require(rows, "missing parent attempts")
    data = bytearray()
    for row in rows:
        line = encode(row)
        data.extend(target.sign(line).hex().encode() + b" " + line + b"\n")
    cached = secure(cache / "history" / sha256(data).hexdigest(), cache)
    destination = secure(target.folder(unit) / "attempts.jsonl", target.base)
    count = 0
    if not cached.exists():
        count = put(cached, data)
    else:
        _count("reused_bytes", len(data))
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    _link(cached, destination)
    return count


def transfer(root, job, grant, namespace):
    """Grant only the assigned immutable operands and required predecessors."""
    source = Journal(root, namespace)
    t = grant["task"]
    if not t["exclusive"]:
        # A member-scoped envelope is portable among this lane's sibling
        # jobs. The primary signing secret never leaves the controller.
        lane = job.parent.parent
        pins(grant["admission"])
        lane_key = Journal(lane, namespace).sign(
            ("member/" + grant["admission"]).encode()
        )
        put(secure(job / "n03" / namespace / "authority.key", job), lane_key)
    target = Journal(job, namespace, True)
    size = 0
    if namespace == "production":
        from . import authority

        size += relay(source, target, "clock")
        if authority.single(root / "fleet"):
            decision = grant["decision"]
            pins(decision)
            proofs = (
                ("lanes", "capacity")
                if "standing" in grant
                else (f"decisions/{decision}",)
            )
            for name in (
                *authority.chain(root / "fleet"),
                *(doc + ext for doc in proofs for ext in (".json", ".sig")),
            ):
                size += put(
                    secure(job / "fleet" / name, job), _read(root / "fleet" / name)
                )
    if t["exclusive"]:
        src, dst = Store(root, namespace), Store(job, namespace)
        schedule = t["key"].split("/")[0]
        model = t["member"].split("/")[1]
        release = grant["release"]
        record = src.get("releases/" + release)
        fields(record["scope"], model=model, stratum=grant["stratum"])
        names = [
            "inputs/" + model,
            "qualifications/" + grant["stratum"],
            "releases/" + release,
            # Native and diagnostic comparisons consume no policy reference.
            *(
                ("references/" + schedule, "references/" + schedule + ".groups")
                if t["audits"]
                else ()
            ),
            "attempts/" + t["key"],
        ]
        if namespace == "production":
            names.append("assessment")
            path = decision_path(root, inputs.ROUTES[model], "recovery")
            size += put(job / path.relative_to(root), _read(path))
            files = [] if authority.single(root / "fleet") else ["reviewer.pem"]
            for pin in (
                {record["decision"]}
                if not files
                else {record["decision"], grant["decision"]}
            ):
                pins(pin)
                files.extend(
                    "decisions/" + pin + suffix for suffix in (".json", ".sig")
                )
            for name in files:
                size += put(
                    secure(job / "fleet" / name, job),
                    _read(root / "fleet" / name),
                )
        for name in names:
            size += tree(src, dst, name)
        return size
    units = plan(read_design())
    key = grant["admission"]
    pins(key)
    member = Path("members") / key
    cache = secure(job.parent.parent / "cache" / key, job.parent.parent)
    if not cache.exists():
        cache.mkdir(mode=0o700, parents=True)
    for name in ("state", "events"):
        cached = secure(cache / name, job.parent.parent)
        if not cached.exists():
            size += put(cached, _read(source.base / member / name))
        else:
            _count("reused_bytes", cached.stat().st_size)
        path = secure(target.base / member / name, job)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        _link(cached, path)
    for relative in (member / "manifest", Path("immutable") / key):
        path = source.base / relative
        if relative.name != "manifest" and not path.exists():
            continue
        if grant.get("physical"):
            size += _cached_group(source, target, path, cache)
        else:
            size += relay(source, target, relative)
    seen = set()

    def copy(u):
        nonlocal size
        if u.key in seen:
            return
        seen.add(u.key)
        for parent in u.parents:
            copy(units[parent])
        if u.family == "isolated":
            return
        if grant.get("physical") and u.key != t["unit"]:
            size += _cached_history(source, target, u, cache)
        else:
            size += ledger(source, target, u)
        for path in source.folder(u).glob("*.group"):
            size += _cached_group(source, target, path, cache)
        if target.folder(u).is_dir():
            sync_directory(target.folder(u))

    from . import handoff

    size += handoff.transfer(root, job, grant, source, target)
    copy(units[t["unit"]])
    return size


def diagnostic(root, job, grant, namespace, reader, *, fence_ns=None):
    """Authenticate in the receiver. An isolated failure has one child as its scope."""
    require(reader.case.key == grant["admission"], "unrelated admission")
    count, publish = _incoming(
        job,
        grant,
        namespace,
        reader.journal,
        reader.units[grant["task"]["unit"]],
        fence_ns,
    )
    if publish is None:
        return count, {}, {}
    return verify_diagnostic(reader, grant["task"], {}, count=count, publish=publish)


def _pin(journal, path, root=None):
    raw = secure(path, root or journal.base).read_bytes()
    body = memoryview(raw)[32:]
    require(
        len(raw) > 32 and hmac.compare_digest(journal.sign(body), raw[:32]),
        "invalid immutable dependency",
    )
    return sha256(body).hexdigest()


def hot_output(job, grant):
    """Authenticate actual finished immutable objects before attesting reuse.

    Only completed packets and the seed can be linked. No mutable history,
    attempt file or process state participates in this cache.
    """
    j = Journal(job, grant["namespace"])
    t = grant["task"]
    unit = plan(read_design())[t["unit"]]
    lane = job.parent.parent
    cache = secure(lane / "cache" / grant["admission"] / "groups", lane)
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    paths = [j.base / "immutable" / grant["admission"]]
    paths.extend(j.path(unit, i) for i in t["groups"] if j.path(unit, i).exists())
    frozen = {}
    for path in paths:
        key = _pin(j, path)
        cached = secure(cache / key, lane)
        if not cached.exists():
            _link(path, cached)
        else:
            require(
                cached.samefile(path) or _pin(j, cached, lane) == key,
                "conflicting cached packet",
            )
        frozen[str(path.relative_to(j.base))] = key
    sync_directory(cache)
    return frozen


def _incoming(job, grant, namespace, target, unit, fence_ns, frozen=None):
    source = Journal(job, namespace)
    task = grant["task"]
    isolated = unit.family == "isolated"
    ids = task["groups"]
    count = ledger(source, target, unit, ids if isolated else [None], fence_ns=fence_ns)
    if fence_ns and not (source.base / "immutable" / grant["admission"]).exists():
        require(not any(source.path(unit, i).exists() for i in ids), "missing seed")
        return count, None

    def install(relative):
        expected = (frozen or {}).get(str(relative))
        here = target.base / relative
        if expected and here.exists():
            require(_pin(target, here) == expected, "different primary packet")
            _count("reused_bytes", here.stat().st_size)
            return 0
        data = _read(secure(source.base / relative, source.base))
        _count("received_bytes", len(data))
        body = memoryview(data)[32:]
        require(
            len(data) > 32
            and hmac.compare_digest(source.sign(body), data[:32])
            and (not frozen or expected == sha256(body).hexdigest()),
            "receipt and packet disagree",
        )
        return put(secure(here, target.base), target.sign(body) + body)

    count += install("immutable/" + grant["admission"])

    def publish(i):
        path = source.path(unit, i)
        if frozen is not None:
            relative = path.relative_to(source.base)
            if str(relative) in frozen:
                return install(relative)
            require(not (target.base / relative).exists(), "omitted immutable prefix")
            return 0
        if not path.exists():
            return 0
        if fence_ns:
            stamp = path.stat()
            if max(stamp.st_ctime_ns, stamp.st_mtime_ns) > fence_ns:
                return 0
        return install(path.relative_to(source.base))

    return count, publish


def capture_diagnostic(job, grant, namespace, target, unit, *, frozen=None):
    """Only the writer may merge histories and install authenticated objects."""
    count, publish = _incoming(job, grant, namespace, target, unit, None, frozen)
    ids = grant["task"]["groups"]
    isolated = unit.family == "isolated"
    rejected = {}
    for i in ids:
        try:
            count += publish(i)
        except (ValueError, TypeError, KeyError) as exc:
            if not isolated:
                raise
            rejected[i] = str(exc)
    return count, rejected


def verify_diagnostic(
    reader, task, rejected, *, count=0, publish=None, expected=None, cache=None
):
    """The serial path streams each child. A detached reader has no publisher."""
    from ..progress import attempts, claims

    if reader.journal.namespace == "production":
        from ..sealed import Projection

        require(
            type(reader.case) is Projection,
            "production readback requires a model-free projection",
        )
    ids = task["groups"]
    unit = reader.units[task["unit"]]
    history = attempts(reader.journal, unit)
    successful = {}
    if cache is None:
        cache = {}
    parents = [reader.read(reader.units[k], cache) for k in unit.parents]
    if expected is not None and expected != {
        k: encode(v.pins) for k, v in cache.items()
    }:
        raise OSError("accepted ledger conflicts with parent readback")
    if unit.family == "isolated":
        child = reader.isolated_reader(unit, parents)
        for i in ids:
            if i in rejected:
                continue
            try:
                if publish is not None:
                    count += publish(i)
                entry = child(i)
                check = claims(history[i], set(entry.pins))
                if i in entry.pins:
                    check(i, entry.attempts[i])
                    successful[i] = entry.pins[i]
            except (ValueError, TypeError, KeyError) as exc:
                rejected[i] = str(exc)
    else:
        if publish is not None:
            count += sum(publish(i) for i in ids)
        entry = reader.read(unit, cache, partial=True)
        check = claims(history[None], set(entry.pins))
        for i, token in entry.attempts.items():
            check(i, token)
        successful = entry.pins
        require(list(successful) == ids[: len(successful)], "non-contiguous checkpoint")
    return count, successful, rejected


def recovery(root, job, grant, namespace, receipt):
    """Only controller-side verification can accept a replicate or authorize replacement."""
    source, target = Store(job, namespace), Store(root, namespace)
    t = grant["task"]
    key = t["key"]
    ref = "references/" + key.split("/")[0]
    count = 0
    if not target.has(ref):
        for prefix in (ref + ".groups", ref):
            count += tree(source, target, prefix)
    for prefix in ("attempts/" + key, "cost", "preflight"):
        count += tree(source, target, prefix)
    paths = commands._locations(target, key)
    if paths and not target.has(paths[-1] + "/end"):
        commands.reconcile(target, key)
    rows = commands.proposed(target, grant, receipt)
    require(rows, "missing attempt")
    index = max(r["block_attempt"] for r in rows)
    last = [r for r in rows if r["block_attempt"] == index]
    require(
        [r["slot"] for r in last] == t["groups"]
        and all(
            r["publication"] == "provisional"
            and r["stratum"] == grant["stratum"]
            and r["release"] == grant["release"]
            and r["decision"] == grant["decision"]
            for r in last
        ),
        "attempt scope",
    )
    retry = (
        index < 2
        and t["family"] == "minimal"
        and all(
            r["disturbed"]
            and (
                r["status"] == "complete" or (r.get("launch") or {}).get("sync_failure")
            )
            for r in last
        )
    )
    # Commit a closed block's disposition even if one policy intrinsically
    # failed. Only its individually verified slots can form matched pairs.
    valid = all(
        r["block_valid"] and r["attempted_position"] == r["actual_position"]
        for r in last
    )
    require(retry or valid, ", ".join(str(r["reason"]) for r in last))
    return (
        count,
        {
            "number": index,
            "accounting": acceptance.accounting(last),
            "attempts": {r["slot"]: r["attempt"] for r in last},
            "block": last[0]["block_id"],
            "reservation": last[0]["reservation"],
            "eligible": [r["slot"] for r in last if r["would_qualify"]],
            "excluded": {
                r["slot"]: r["reason"] for r in last if not r["would_qualify"]
            },
        },
        retry,
    )


def retain_interruption(root, job, grant, namespace):
    """Preserve expired work, including tickets and incomplete audit streams."""
    source, target = Store(job, namespace), Store(root, namespace)
    key = grant["task"]["key"]
    ref = "references/" + key.split("/")[0]
    if not target.has(ref):
        for prefix in (ref + ".groups", ref):
            tree(source, target, prefix)
    for prefix in ("attempts/" + key, "cost", "preflight"):
        tree(source, target, prefix)
    commands.reconcile(target, key)


def pulse(job, secret, grant, at, checkpoint=None):
    """Append one authenticated, generation-specific interval, never overwrite a gap."""
    index, previous = (
        (0, None) if checkpoint is None else (checkpoint["index"] + 1, checkpoint["at"])
    )
    row = {
        "token": grant["token"],
        "generation": grant["generation"],
        "index": index,
        "previous": previous,
        "at": at,
    }
    from .deadline import writes_before

    until = min(grant["stop"], (previous or at) + grant["lease_ns"])
    with writes_before(until):
        send(job / "beats" / str(index), secret, row, new=True)
    return row


def renewal(job, secret, grant, row, observed):
    """Read only the suffix after the durable SQLite checkpoint.

    Observe time before scanning. A later heartbeat can be processed on the
    next pass, but cannot repair an expired interval retroactively.
    """
    prior = json.loads(row["beat"]) if row["beat"] else None
    expiry = row["expires"]
    previous = prior["at"] if prior else None
    index = prior["index"] + 1 if prior else 0
    limit = 2 + 3 * (grant["stop"] - row["started"]) // grant["lease_ns"]
    while index < limit:
        path = job / "beats" / str(index)
        if not path.exists():
            break
        item = receive(path, secret, timestamp=True)
        fields(
            item,
            token=grant["token"],
            generation=grant["generation"],
            index=index,
            previous=previous,
        )
        at = item["at"]
        require(type(at) is int and (previous or row["started"]) <= at, "invalid pulse")
        if max(at, item["written_ns"]) > min(expiry, observed):
            break
        expiry = min(grant["stop"], at + grant["lease_ns"])
        prior = {"index": index, "at": at}
        previous = at
        index += 1
    return prior, expiry
