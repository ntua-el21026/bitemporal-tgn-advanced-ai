"""Immutable private observations. The owner and execution code are trusted."""

import fcntl
import hmac
import json
import secrets
import time
import zlib
from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path

from ..admission import _implementation
from ..design import read_design, require
from ..evidence import unique
from ..journal import Journal, atomic, private_dir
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

    def put(self, key, value, *, binary=False):
        data = value if binary else zlib.compress(canonical(value), 1)
        pin = self._sign(key, data)
        atomic(self.base / key, pin + data, new=True)
        return pin.hex()

    def get(self, key, *, binary=False, raw=False):
        path = self.base / key
        require(
            not path.is_symlink() and path.resolve().is_relative_to(self.base),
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
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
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
