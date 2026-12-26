"""Private, authenticated group commits for untimed acquisition.

A writer owns an exclusive lock for one trajectory (or one independent child).
The namespace key stays with the trusted course owner. It protects against
untrusted input files, not code running with that owner's privileges.
"""

import fcntl
import hmac
import json
import os
import resource
import secrets
import struct
import time
import zlib
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile

from .design import require
from .lineage import digest


def private_dir(root):
    root = root.resolve()
    require(
        root.is_dir()
        and root.stat().st_uid == os.getuid()
        and not root.stat().st_mode & 0o077
        and not root.is_relative_to(Path.cwd().resolve()),
        "owner-only external directory",
    )
    return root


def atomic(path, data, *, new=False):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as out:
        tmp = Path(out.name)
        out.write(data)
        out.flush()
        os.fsync(out.fileno())
    try:
        if new:
            os.link(tmp, path)
        else:
            tmp.replace(path)
        fd = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        tmp.unlink(missing_ok=True)


def encode(row):
    return json.dumps(row, separators=(",", ":"), allow_nan=False).encode()


class Journal:
    def __init__(self, root, namespace, create=False):
        require(namespace in ("development", "production"), "namespace")
        self.base = private_dir(root) / "n03" / namespace
        self.namespace = namespace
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
    def writer(self, u, child=None):
        folder = self.folder(u)
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        with (folder / f"{child}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            start = time.monotonic_ns()
            attempt = secrets.token_hex(16)

            def log(stage):
                data = encode(
                    {
                        "key": u.key,
                        "child": child,
                        "attempt": attempt,
                        "stage": stage,
                        "time_ns": time.time_ns(),
                        "elapsed_ns": time.monotonic_ns() - start,
                        "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    }
                )
                with (folder / "attempts.jsonl").open("ab", buffering=0) as f:
                    f.write(data + b"\n")
                    os.fsync(f.fileno())

            log("started")
            try:
                yield attempt
            except BaseException:
                log("failed")
                raise
            else:
                log("closed")

    def path(self, u, i):
        return self.folder(u) / f"{i}.group"

    def save(self, u, i, record, blob, start):
        path = self.path(u, i)
        record["checkpoint_bytes"] = len(blob)
        record["work_ns"] = time.monotonic_ns() - start
        content = zlib.compress(encode(record), level=1)
        packed = struct.pack(">Q", len(content)) + content + blob
        pin = self.sign(packed)
        atomic(path, pin + packed, new=True)
        return pin.hex()

    def load(self, u, i, *, resume=False):
        data = self.path(u, i).read_bytes()
        require(
            hmac.compare_digest(self.sign(memoryview(data)[32:]), data[:32]),
            "group authentication",
        )
        end = 40 + struct.unpack(">Q", data[32:40])[0]
        record = json.loads(zlib.decompress(data[40:end]))
        require(
            len(data) - end == record["checkpoint_bytes"]
            and record["group"] == i
            and record["unit"] == u.key
            and record["namespace"] == self.namespace,
            "group binding",
        )
        return record, data[end:] if resume else None, data[:32].hex()
