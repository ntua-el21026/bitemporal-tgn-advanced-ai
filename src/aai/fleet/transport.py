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


@contextmanager
def meter():
    """Envelope I/O only. No inference about network or filesystem caching."""
    counters = {"read_bytes": 0, "installed_bytes": 0}
    token = _meters.set(counters)
    try:
        yield counters
    finally:
        _meters.reset(token)


def _count(name, size):
    current = _meters.get()
    if current is not None:
        current[name] += size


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
            yield prefix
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
    for row in source.attempts(u):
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
            for name in (
                *authority.chain(root / "fleet"),
                f"decisions/{decision}.json",
                f"decisions/{decision}.sig",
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
            "references/" + schedule,
            "references/" + schedule + ".groups",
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
        path = secure(target.base / member / name, job)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        _link(cached, path)
    size += relay(source, target, member / "manifest")
    if (source.base / "immutable" / key).exists():
        size += relay(source, target, "immutable/" + key)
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
        size += ledger(source, target, u)
        for path in source.folder(u).glob("*.group"):
            size += _cached_group(source, target, path, cache)
        if target.folder(u).is_dir():
            sync_directory(target.folder(u))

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


def _incoming(job, grant, namespace, target, unit, fence_ns):
    source = Journal(job, namespace)
    task = grant["task"]
    isolated = unit.family == "isolated"
    ids = task["groups"]
    count = ledger(source, target, unit, ids if isolated else [None], fence_ns=fence_ns)
    if fence_ns and not (source.base / "immutable" / grant["admission"]).exists():
        require(not any(source.path(unit, i).exists() for i in ids), "missing seed")
        return count, None
    count += relay(source, target, "immutable/" + grant["admission"])

    def publish(i):
        path = source.path(unit, i)
        if not path.exists():
            return 0
        if fence_ns:
            stamp = path.stat()
            if max(stamp.st_ctime_ns, stamp.st_mtime_ns) > fence_ns:
                return 0
        return relay(source, target, path.relative_to(source.base))

    return count, publish


def capture_diagnostic(job, grant, namespace, target, unit):
    """Only the writer may merge histories and install authenticated objects."""
    count, publish = _incoming(job, grant, namespace, target, unit, None)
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
