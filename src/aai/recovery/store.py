"""Immutable private observations. The owner and execution code are trusted."""

import fcntl
import hmac
import json
import os
import secrets
import stat
import time
import zlib
from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from ..admission import _implementation
from ..design import read_design, require
from ..evidence import unique
from ..journal import Journal, atomic, export_lock, physical, private_dir
from ..lineage import digest
from ..readback import canonical

INVALID = (
    OSError,
    ValueError,
    TypeError,
    IndexError,
    KeyError,
    RuntimeError,
    zlib.error,
    OverflowError,
)


def producer():
    here = Path(__file__).parent
    files = [
        p
        for p in here.glob("*.py")
        if p.stem not in ("report", "figures", "reduction", "__main__")
    ]
    files += [
        here.parent / f"{name}.py"
        for name in (
            "journal",
            "campaign",
            "assignment",
            "acquire",
            "restart",
            "deltas",
            "worker",
            "plan",
            "progress",
            "outcomes",
            "publication",
            "sealed",
        )
    ]
    return digest(
        [
            asdict(read_design()),
            _implementation(),
            {p.name: sha256(p.read_bytes()).hexdigest() for p in files},
        ]
    )


class Store:
    def __init__(self, root, namespace, *, create=False, exercise=False):
        self.root = private_dir(root)
        self.namespace = namespace
        self.journal = Journal(
            self.root, namespace, create and namespace == "development"
        )
        self.branch = "independent" if exercise else "primary"
        self.base = self.root / "n04" / namespace / self.branch
        self.version = producer()

    def clock(self):
        if self.namespace == "production":
            from ..campaign import require_clock

            return require_clock(self.root)
        return None

    def _sign(self, key, data):
        require(
            not Path(key).is_absolute() and ".." not in Path(key).parts, "store path"
        )
        identity = ["N04-v1", self.namespace, self.branch, self.version, key]
        return self.journal.sign(canonical(identity) + b"\n" + data)

    def staging(self, key, nonce=None):
        # The staging directory is a sibling of the entire signed tree.
        # Authenticate the whole alias name, not merely a filename pattern.
        if nonce is None:
            nonce = secrets.token_hex(16)
        tag = self.journal.sign(
            canonical(["installation-v1", self.namespace, self.branch, key, nonce])
        ).hex()
        return self.base.parent / (".install-" + self.branch) / (nonce + "." + tag)

    def verify_links(self, key):
        """The only lawful second link is our own interrupted installation."""
        path = self.base / key
        current = path.lstat()
        require(stat.S_ISREG(current.st_mode), "unexpected transfer type")
        if current.st_nlink == 1:
            return
        stage = self.staging(key)
        require(
            current.st_nlink == 2 and stage.parent.resolve() == physical(stage.parent),
            "unexpected object links",
        )
        for candidate in stage.parent.iterdir():
            entry = candidate.lstat()
            if stat.S_ISREG(entry.st_mode) and os.path.samestat(entry, current):
                nonce = candidate.name.partition(".")[0]
                if len(nonce) == 32 and candidate == self.staging(key, nonce):
                    return
        raise ValueError("unrecognized object alias")

    def put(self, key, value, *, binary=False):
        data = value if binary else zlib.compress(canonical(value), 1)
        pin = self._sign(key, data)
        atomic(self.base / key, pin + data, new=True, staging=self.staging(key))
        return pin.hex()

    def get(self, key, *, binary=False, raw=False):
        path = self.base / key
        require(
            path.is_relative_to(self.base)
            and not path.is_symlink()
            and path.resolve() == physical(path),
            "object path",
        )
        data = path.read_bytes()
        require(
            hmac.compare_digest(self._sign(key, data[32:]), data[:32]),
            f"authentication of {key}",
        )
        if binary:
            return data[32:]
        from .chunks import open_rows

        record = json.loads(zlib.decompress(data[32:]), object_pairs_hook=unique)
        return record if raw else open_rows(self, key, record)

    def has(self, key):
        return (self.base / key).is_file()

    def once(self, key, fn):
        if self.has(key):
            return self.get(key)
        result = fn()
        self.put(key, result)
        return result

    @contextmanager
    def writer(self, key):
        folder = self.base / "locks"
        folder.mkdir(parents=True, mode=0o700, exist_ok=True)
        with (folder / digest(key)).open("a") as f:
            lock = export_lock if key == "handoff" else fcntl.flock
            lock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    @contextmanager
    def cost(self, name):
        """Inclusive phase envelope, distinct from any service interval."""
        token = secrets.token_hex(16)
        start = time.monotonic_ns()
        key = "cost/" + token
        self.put(key + "/begin", {"phase": name, "at": time.time_ns()})
        status = "interrupted"
        try:
            yield
            status = "complete"
        finally:
            self.put(
                key + "/end",
                {"status": status, "elapsed_ns": time.monotonic_ns() - start},
            )
