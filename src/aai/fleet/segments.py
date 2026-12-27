"""Bounded lossless transport for immutable evidence and review records.

Records are opaque bytes, including their native envelopes and signatures.
This secondary index neither replaces native verification nor frees its source.
"""

import hashlib
import hmac
import json
import lzma
import struct

from ..design import require
from ..evidence import unique
from ..journal import atomic, encode
from ..lineage import digest

_HEADER = struct.Struct(">8sQ")
_MAGIC = b"AAIidx01"
_BLOCK = 2 << 20
_INDEX = 1 << 20


def pack(journal, path, scope, records, *, limit):
    """Build an immutable bounded segment. Reserve both source and output."""
    require(journal.namespace == "development", "unregistered archive")
    require(type(limit) is int and limit > 0, "missing archive limit")
    offset = total = 0
    payload, blocks, index = [], [], {}
    raw = bytearray()

    def flush():
        nonlocal offset
        if not raw:
            return
        data = lzma.compress(raw, preset=1)
        if len(data) >= len(raw):
            data = bytes(raw)
        blocks.append([offset, len(data), len(raw), hashlib.sha256(data).hexdigest()])
        payload.append(data)
        offset += len(data)
        raw.clear()

    for name, value in records:
        require(type(name) is str and name and name not in index, "duplicate evidence")
        require(
            type(value) is bytes and 0 < len(value) <= limit - total,
            "segment input limit",
        )
        if raw and len(raw) + len(value) > _BLOCK:
            flush()
        index[name] = [
            len(blocks),
            len(raw),
            len(value),
            hashlib.sha256(value).hexdigest(),
        ]
        raw.extend(value)
        total += len(value)
    flush()
    require(index, "empty segment")
    directory = encode({"scope": digest(scope), "blocks": blocks, "index": index})
    header = _HEADER.pack(_MAGIC, len(directory))
    require(
        len(directory) <= _INDEX
        and len(header) + 32 + len(directory) + offset <= limit,
        "segment output limit",
    )
    atomic(
        path,
        b"".join([header, journal.sign(header + directory), directory, *payload]),
        new=True,
    )
    return digest([digest(scope), index])


class Segment:
    """Authenticate the index and open only the requested block. No extraction paths."""

    def __init__(self, journal, path, scope, expected, *, limit):
        require(
            journal.namespace == "development" and type(limit) is int and limit > 0,
            "segment authority",
        )
        require(
            not path.is_symlink() and path.is_file() and path.stat().st_size <= limit,
            "segment size or type",
        )
        with path.open("rb") as stream:
            header = stream.read(_HEADER.size)
            magic, size = _HEADER.unpack(header)
            require(magic == _MAGIC and size <= _INDEX, "invalid index")
            mac, data = stream.read(32), stream.read(size)
            require(
                len(data) == size
                and hmac.compare_digest(mac, journal.sign(header + data)),
                "index authentication",
            )
            self.base = stream.tell()
        doc = json.loads(data, object_pairs_hook=unique)
        self.index, self.blocks = doc["index"], doc["blocks"]
        require(
            doc["scope"] == digest(scope)
            and digest([doc["scope"], self.index]) == expected,
            "different segment or scope",
        )
        offset = total = 0
        for start, n, length, _ in self.blocks:
            require(
                start == offset and 0 < n <= length <= limit - total, "block layout"
            )
            offset += n
            total += length
        require(offset + self.base == path.stat().st_size, "incomplete segment")
        self.path = path
        self.last = None

    def read(self, name):
        block, start, n, key = self.index[name]
        if self.last is None or self.last[0] != block:
            pos, size, length, pin = self.blocks[block]
            with self.path.open("rb") as stream:
                stream.seek(self.base + pos)
                data = stream.read(size)
            require(
                len(data) == size and hashlib.sha256(data).hexdigest() == pin,
                "changed evidence block",
            )
            if size < length:
                decoder = lzma.LZMADecompressor(memlimit=16 << 20)
                data = decoder.decompress(data, max_length=length + 1)
                require(
                    decoder.eof and not decoder.unused_data and len(data) == length,
                    "malformed compressed evidence",
                )
            self.last = block, data
        value = self.last[1][start : start + n]
        require(
            len(value) == n and hashlib.sha256(value).hexdigest() == key,
            "record integrity",
        )
        return value
