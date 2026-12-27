"""Private, authenticated group commits for untimed acquisition.

A writer owns an exclusive lock for one trajectory (or one independent child).
The namespace key stays with the trusted course owner. It protects against
untrusted input files, not code running with that owner's privileges.
"""

import fcntl
import hashlib
import hmac
import json
import os
import resource
import secrets
import struct
import time
import zlib
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from weakref import WeakKeyDictionary, WeakValueDictionary

from .design import require
from .lineage import digest

_pinned = ContextVar("pinned_mounts", default=())


@contextmanager
def pin(prefix, root):
    """Preserve the caller's open mount descriptor through journal construction."""
    token = _pinned.set((*_pinned.get(), (prefix, root)))
    try:
        yield
    finally:
        _pinned.reset(token)


def physical(path):
    for prefix, root in _pinned.get():
        if path.is_relative_to(prefix):
            return root / path.relative_to(prefix)
    return path


def private_dir(root):
    resolved = root.resolve()
    if physical(root) != root:
        require(resolved == physical(root), "detached or redirected private root")
    else:
        root = resolved
    require(
        root.is_dir()
        and root.stat().st_uid == os.getuid()
        and not root.stat().st_mode & 0o077
        and not resolved.is_relative_to(Path.cwd().resolve()),
        "owner-only external directory",
    )
    return root


def export_lock(stream, mode):
    """Fence native writers against local flock and NFS whole-file record locks."""
    fcntl.flock(stream, mode)
    # A Linux NFS client already translates flock to a record lock. Taking
    # another on that descriptor could conflict with the client's own lock.
    # Only the native end takes both. The caller owns this file until close.
    if physical(Path(stream.name)) == Path(stream.name):
        fcntl.lockf(stream, mode)


def sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic(path, data, *, new=False, staging=None):
    """Install by a single name operation.

    Recovery streams use an authenticated temporary name outside their
    inventory. Until link succeeds no name exists in the committed tree.
    """
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if staging is not None:
        require(new, "recovery staging requires an immutable object")
        directory = staging.parent
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(directory.resolve() == physical(directory), "redirected staging")
    tmp = staging or path.with_name(".install-" + secrets.token_hex(16))
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as out:
        try:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
            from .fleet.deadline import check_write

            check_write()
            if new:
                os.link(tmp, path)
            else:
                tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)
    sync_directory(path.parent)
    if staging is not None:
        sync_directory(directory)


def encode(row):
    return json.dumps(row, separators=(",", ":"), allow_nan=False).encode()


class Journal:
    def __init__(self, root, namespace, create=False):
        require(namespace in ("development", "production"), "namespace")
        self.base = private_dir(root) / "n03" / namespace
        self.namespace = namespace
        self.members = WeakValueDictionary()
        self.observed = WeakKeyDictionary()
        self.active = {}
        self.packet_limits = {}
        path = self.base / "authority.key"
        if create and not path.exists():
            try:
                atomic(path, secrets.token_bytes(32), new=True)
            except FileExistsError:
                pass
        self.secret = path.read_bytes()
        require(
            len(self.secret) == 32 and path.stat().st_mode & 0o077 == 0, "authority"
        )

    def sign(self, data):
        return hmac.digest(self.secret, data, "sha256")

    def folder(self, u):
        return self.base / digest(u.key)

    @contextmanager
    def writer(self, u, child=None, *, scope=None, packet=None):
        folder = self.folder(u)
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        with (folder / f"{child}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            start = time.monotonic_ns()
            attempt = secrets.token_hex(16)

            if scope is not None:
                require(
                    self.namespace == "development" and u.family == "isolated"
                    and type(child) is int and type(packet) is int and packet > 0
                    and not self.path(u, child).exists(), "duplicate or invalid package",
                )
                earlier = (r for r in self.attempts(u) if r["child"] == child)
                require(
                    all(
                        r["stage"] != "failed" and "scope" in r
                        and r["scope"]["task"] == scope["task"]
                        and r["scope"]["generation"] < scope["generation"]
                        for r in earlier
                    ), "unresolved attempt or stale generation",
                )
                self.packet_limits[attempt] = packet
            self.active[attempt] = []

            def log(stage):
                data = encode(
                    {
                        "key": u.key,
                        "child": child,
                        **({"scope": scope} if scope is not None else {}),
                        "attempt": attempt,
                        "stage": stage,
                        "committed": self.active[attempt],
                        "time_ns": time.time_ns(),
                        "elapsed_ns": time.monotonic_ns() - start,
                        "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    }
                )
                with (folder / "attempts.jsonl").open("ab", buffering=0) as f:
                    export_lock(f, fcntl.LOCK_EX)
                    line = self.sign(data).hex().encode() + b" " + data + b"\n"
                    require(f.write(line) == len(line), "incomplete attempt record")
                    os.fsync(f.fileno())

            log("started")
            try:
                yield attempt
            except KeyboardInterrupt:
                log("interrupted")
                raise
            except BaseException:
                log("failed")
                raise
            else:
                log("closed")
            finally:
                self.active.pop(attempt)
                self.packet_limits.pop(attempt, None)

    def attempts(self, u):
        path = self.folder(u) / "attempts.jsonl"
        if not path.is_file():
            return []
        rows = []
        with path.open("rb") as f:
            fcntl.flock(f, fcntl.LOCK_SH)
            for line in f:
                pin, data = line.removesuffix(b"\n").split(b" ", 1)
                require(
                    hmac.compare_digest(self.sign(data).hex().encode(), pin),
                    "attempt authentication",
                )
                row = json.loads(data)
                require(row["key"] == u.key, "attempt unit")
                rows.append(row)
        return rows

    def attach(self, case):
        self.members[f"{case.dataset}/{case.model}/{case.seed}"] = case

    def seed(self, case, *, create=False):
        from . import deltas

        path = self.base / "immutable" / case.key
        if create and case not in self.observed and not path.exists():
            body = zlib.compress(encode(deltas.seed(case)))
            try:
                atomic(path, self.sign(body) + body, new=True)
            except FileExistsError:
                pass
        data = path.read_bytes()
        require(
            hmac.compare_digest(self.sign(data[32:]), data[:32]), "immutable dependency"
        )
        if self.observed.get(case) != data[:32]:
            deltas.prepare(case, json.loads(zlib.decompress(data[32:])))
            self.observed[case] = data[:32]
        return data[:32].hex()

    def path(self, u, i):
        return self.folder(u) / f"{i}.group"

    def save(self, u, i, record, blob, start, *, base=None, simple=False):
        """One independently signed group. Only the preceding delta is referenced."""
        from .deltas import encode_group

        path = self.path(u, i)
        record["checkpoint_bytes"] = len(blob)
        record["work_ns"] = time.monotonic_ns() - start
        previous, link = base if base else (None, None)
        if simple:
            require(self.namespace == "development", "simple benchmark only")
            body = {"raw": record}
        else:
            body = {
                "delta": encode_group(record, previous, self.members[u.member]),
                "from": [previous["unit"], previous["group"], link]
                if previous
                else None,
            }
        content = zlib.compress(encode(body), level=1)
        packed = struct.pack(">Q", len(content)) + content + blob
        pin = self.sign(packed)
        limit = self.packet_limits.get(record["attempt"])
        if limit is not None:
            require(len(pin) + len(packed) <= limit, "child packet exceeds reservation")
        atomic(path, pin + packed, new=True)
        self.active[record["attempt"]].append(i)
        # Cross-store links identify authenticated content. A scoped receiver
        # can replace the envelope without changing any scientific dependency.
        return hashlib.sha256(packed).hexdigest()

    def load(self, u, i, *, resume=False, prior=None):
        """Authenticate every dependency, streaming forward from a periodic base."""
        from .deltas import decode_group

        case = self.members[u.member]
        chain = []
        key, index, expect = u.key, i, None
        parent = blob = None
        while True:
            path = self.base / digest(key) / f"{index}.group"
            data = path.read_bytes()
            pin = hashlib.sha256(memoryview(data)[32:]).digest()
            require(
                hmac.compare_digest(self.sign(memoryview(data)[32:]), data[:32])
                and (expect is None or pin.hex() == expect),
                "group authentication",
            )
            end = 40 + struct.unpack(">Q", data[32:40])[0]
            body = json.loads(zlib.decompress(data[40:end]))
            if not chain:
                result_pin = pin.hex()
                blob = data[end:] if resume else None
            chain.append((body, key, index, len(data) - end))
            dep = body.get("from")
            if not dep:
                break
            require(
                len(chain) <= 8 and dep[0] in (u.key, *u.parents), "delta dependency"
            )
            key, index, expect = dep
            if prior and prior[1] == expect:
                parent = prior[0]
                require(
                    (parent["unit"], parent["group"]) == (key, index), "prior binding"
                )
                break
        for body, key, index, length in reversed(chain):
            if "raw" in body:
                require(self.namespace == "development", "foreign plain record")
                parent = body["raw"]
            else:
                parent = decode_group(body["delta"], parent, case)
            require(
                length == parent["checkpoint_bytes"]
                and parent["group"] == index
                and parent["unit"] == key
                and parent["namespace"] == self.namespace,
                "group binding",
            )
        return parent, blob, result_pin
