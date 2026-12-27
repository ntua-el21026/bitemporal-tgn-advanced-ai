"""One authenticated N04 observation at a time, independent of the policy pool.

Each content link covers the preceding link, ordinal and the complete row.
The signed outer record fixes the namespace, object key, chain tip and count.
Re-authentication on another machine preserves the content links.
"""

import json
import secrets
import struct
import zlib
from contextlib import contextmanager
from contextvars import ContextVar
from hashlib import sha256
from time import monotonic_ns

from ..design import require
from ..evidence import unique
from ..readback import canonical

_SINK = ContextVar("n04_evidence", default=None)
_HEAD = struct.Struct(">I32s")
_EMPTY = bytes(32)
_SCHEMA = "n04-group-chain-v1"


@contextmanager
def stream_to(store, key):
    """Select an attempt-specific sink without changing the synchronization hooks."""
    token = _SINK.set((store, key))
    try:
        yield
    finally:
        _SINK.reset(token)


class Writer:
    def __init__(self, store, key):
        self.store = store
        self.key = key
        self.prefix = key + ".groups/" + secrets.token_hex(16)
        self.count = self.written = self.elapsed_ns = 0
        self.tail = _EMPTY

    def append(self, row):
        start = monotonic_ns()
        data = _HEAD.pack(self.count, self.tail) + zlib.compress(canonical(row), 1)
        self.store.put(f"{self.prefix}/{self.count}", data, binary=True)
        self.tail = sha256(data).digest()
        self.written += 32 + len(data)
        self.count += 1
        self.elapsed_ns += monotonic_ns() - start

    def descriptor(self):
        return {
            "schema": _SCHEMA,
            "key": self.key,
            "prefix": self.prefix,
            "count": self.count,
            "tail": self.tail.hex(),
            "journal_bytes": self.written,
            "journal_ns": self.elapsed_ns,
        }


def collect(w):
    sink = _SINK.get()
    if sink is None:
        # Tiny reference fixtures retain the original simple in-memory API.
        require(
            w.case.namespace == "development",
            "production requires a durable group sink",
        )
        return []
    store, key = sink
    require(store.namespace == w.case.namespace, "foreign stream namespace")
    return Writer(store, key)


def freeze(groups):
    return groups.descriptor() if isinstance(groups, Writer) else groups


class Rows:
    """A repeatable ordered reader. No success until the chain tip is checked."""

    def __init__(self, store, key, descriptor):
        self.store = store
        self.record = descriptor
        nonce = descriptor["prefix"].rsplit("/", 1)[-1]
        require(
            descriptor["schema"] == _SCHEMA
            and descriptor["key"] == key
            and descriptor["prefix"] == key + ".groups/" + nonce
            and len(nonce) == 32
            and bytes.fromhex(nonce).hex() == nonce
            and type(descriptor["count"]) is int
            and descriptor["count"] >= 0,
            "invalid evidence chain identity",
        )

    def __len__(self):
        return self.record["count"]

    def _links(self):
        parent = _EMPTY
        size = 0
        for i in range(len(self)):
            data = self.store.get(f"{self.record['prefix']}/{i}", binary=True)
            require(
                data.startswith(_HEAD.pack(i, parent)), "out-of-order evidence chunk"
            )
            parent = sha256(data).digest()
            size += 32 + len(data)
            yield parent, data
        require(
            parent.hex() == self.record["tail"]
            and size == self.record["journal_bytes"],
            "incomplete or changed evidence chain",
        )

    def authenticate(self):
        """Recheck every signed link and the descriptor before reusing a result."""
        for _ in self._links():
            pass

    @staticmethod
    def _decode(data):
        return json.loads(zlib.decompress(data[_HEAD.size :]), object_pairs_hook=unique)

    def __iter__(self):
        for _, data in self._links():
            yield self._decode(data)

    def reference_words(self, cache):
        """Immutable comparison keys only. Every pass authenticates the whole chain."""
        from ..lineage import digest

        for link, data in self._links():
            words = cache.get(link)
            if words is None:
                row = self._decode(data)
                words = digest(
                    [row[k] for k in ("tick", "index", "positions", "state", "answers")]
                )
                if len(cache) >= 8192:
                    cache.popitem(last=False)
                cache[link] = words
            yield words


def open_rows(store, key, record):
    result = record.get("result", record) if isinstance(record, dict) else None
    if isinstance(result, dict) and isinstance(result.get("groups"), dict):
        result["groups"] = Rows(store, key, result["groups"])
    return record


def interrupted_rows(store, key):
    """Only for accounting. An unfinished chain cannot establish completion."""
    folder = store.base / (key + ".groups")
    if not folder.exists():
        return
    candidates = list(folder.iterdir())
    require(len(candidates) == 1, "ambiguous interrupted chain")
    nonce = candidates[0].name
    require(
        len(nonce) == 32 and bytes.fromhex(nonce).hex() == nonce, "invalid chain path"
    )
    parent = _EMPTY
    i = 0
    while store.has(f"{key}.groups/{nonce}/{i}"):
        data = store.get(f"{key}.groups/{nonce}/{i}", binary=True)
        require(data.startswith(_HEAD.pack(i, parent)), "interrupted chain order")
        parent = sha256(data).digest()
        yield json.loads(zlib.decompress(data[_HEAD.size :]), object_pairs_hook=unique)
        i += 1
