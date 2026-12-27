"""Indexed exact decision bytes for the single successor writer.

Callers sign the transition separately. The owner authenticates every stored
block, including rejected decisions, in the same transaction as its effects.
A detached restore must supply the independently retained (height, head).
"""

import hmac
import zlib
from hashlib import sha256
from struct import Struct

from ..design import require
from ..journal import encode

SCHEMA = """
CREATE TABLE IF NOT EXISTS history(
    height INTEGER PRIMARY KEY, label TEXT UNIQUE, previous BLOB, seal BLOB, body BLOB);
"""
STRIDE = 8
MAXIMUM = 16 << 20
_LENGTHS = Struct(">IIIII")


def _match(a, b):
    lo, hi = 0, min(len(a), len(b)) + 1
    while lo + 1 < hi:
        mid = (lo + hi) // 2
        if a[:mid] == b[:mid]:
            lo = mid
        else:
            hi = mid
    return lo


def _pack(raw, prior):
    # Sequence and time often change before a large, almost unchanged map.
    # Find one exact inner run after the header, then reuse a common suffix.
    head = offset = 0
    run = _match(raw, prior)
    if run < 1024 and len(raw) >= 1088:
        pos = prior.find(raw[1024:1088], 0, 4096)
        if pos >= 0:
            middle = _match(raw[1024:], prior[pos:])
            if middle > run:
                head, offset, run = 1024, pos, middle
    right = _match(raw[head + run :][::-1], prior[offset + run :][::-1]) if prior else 0
    literal = raw[:head] + raw[head + run : len(raw) - right]
    return _LENGTHS.pack(len(raw), head, offset, run, right) + zlib.compress(literal, 1)


def _unpack(body, prior):
    size, head, offset, run, right = _LENGTHS.unpack_from(body)
    require(
        head + run + right <= size <= MAXIMUM and offset + run + right <= len(prior),
        "invalid delta",
    )
    stream = zlib.decompressobj()
    middle = stream.decompress(body[_LENGTHS.size :], size - run - right + 1)
    require(
        stream.eof
        and not stream.unused_data
        and not stream.unconsumed_tail
        and len(middle) == size - run - right,
        "invalid decision length",
    )
    return (
        middle[:head]
        + prior[offset : offset + run]
        + middle[head:]
        + prior[len(prior) - right :]
    )


class Decisions:
    def __init__(self, db, secret, identity):
        self.db = db
        self.key = hmac.digest(secret, encode(["decisions-v2", identity]), "sha256")

    def _seal(self, n, label, previous, body):
        return hmac.digest(
            self.key, encode([n, label]) + previous + sha256(body).digest(), "sha256"
        )

    def head(self):
        row = self.db.execute(
            "select height,seal from history order by height desc limit 1"
        ).fetchone()
        return tuple(row) if row else (0, bytes(32))

    def append(self, label, raw):
        require(
            self.db.in_transaction
            and type(raw) is bytes
            and len(raw) <= MAXIMUM
            and type(label) is str
            and 0 < len(label) <= 128,
            "invalid decision append",
        )
        n, previous = self.head()
        prior = (
            b""
            if n % STRIDE == 0
            else self._range(n - n % STRIDE + 1, n, previous)[-1][1]
        )
        body = _pack(raw, prior)
        seal = self._seal(n + 1, label, previous, body)
        self.db.execute(
            "insert into history values(?,?,?,?,?)",
            (n + 1, label, previous, seal, body),
        )
        return seal

    def _range(self, start, end, expected):
        before = bytes(32) if start == 1 else None
        raw = b""
        records = []
        for n, label, prev, seal, body in self.db.execute(
            "select * from history where height between ? and ? order by height",
            (start, end),
        ):
            require(
                n == start + len(records)
                and (before is None or prev == before)
                and hmac.compare_digest(seal, self._seal(n, label, prev, body)),
                "altered decision",
            )
            raw = _unpack(body, raw)
            records.append((label, raw))
            before = seal
        require(
            len(records) == end - start + 1 and before == expected,
            "missing or stale decision",
        )
        return records

    def read(self, label, seal):
        row = self.db.execute(
            "select height from history where label=?", (label,)
        ).fetchone()
        require(row, "missing decision")
        n = row[0]
        return self._range(n - (n - 1) % STRIDE, n, seal)[-1][1]

    def restore(self, head):
        """Stream a contiguous authenticated snapshot, including every negative."""
        require(self.head() == head, "different decision head")
        last = bytes(32)
        for start in range(1, head[0] + 1, STRIDE):
            end = min(start + STRIDE - 1, head[0])
            first = self.db.execute(
                "select previous from history where height=?", (start,)
            ).fetchone()
            tail = self.db.execute(
                "select seal from history where height=?", (end,)
            ).fetchone()
            require(first and tail and first[0] == last, "broken decision chain")
            last = tail[0]
            yield from self._range(start, end, last)
        require(last == head[1], "unanchored decision")
