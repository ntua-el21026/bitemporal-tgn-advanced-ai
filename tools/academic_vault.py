"""Private archive protocol. Broker holds the S3 session and recovery key."""

import base64
import collections
import hashlib
import hmac
import json
import os
import sqlite3
import stat
import threading
import time
import zlib
from pathlib import Path

MIB = 1 << 20
CHUNK = 16 * MIB
NAMESPACE = "research/v1/"


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def encode(x):
    return json.dumps(
        x, separators=(",", ":"), sort_keys=True, allow_nan=False
    ).encode()


def secret(path):
    path = Path(path)
    st = path.lstat()
    require(
        path.is_absolute()
        and path.resolve(strict=True) == path
        and stat.S_ISREG(st.st_mode)
        and st.st_uid == os.getuid()
        and st.st_nlink == 1
        and not st.st_mode & 0o077,
        "unsafe key",
    )
    key = path.read_bytes()
    require(len(key) == 32, "bad key")
    return key


def derive(master, context):
    return hmac.digest(master, ("archive-v1/" + context).encode(), "sha256")


def seal(key, data, name):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    require(len(data) <= CHUNK, "oversize")
    nonce = os.urandom(12)
    compressed = zlib.compress(data, 1)
    body = b"Z" + compressed if len(compressed) < len(data) else b"R" + data
    return nonce + AESGCM(key).encrypt(nonce, body, name.encode())


def unseal(key, raw, name):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    body = AESGCM(key).decrypt(raw[:12], raw[12:], name.encode())
    require(body[:1] in (b"R", b"Z"), "encoding")
    if body[:1] == b"Z":
        decoder = zlib.decompressobj()
        data = decoder.decompress(body[1:], CHUNK + 1)
        require(
            decoder.eof and not decoder.unused_data and not decoder.unconsumed_tail,
            "compression",
        )
    else:
        data = body[1:]
    require(len(data) <= CHUNK, "size")
    return data


class Vault:
    """The adapter supplies a TLS client, bucket, inventory and conditional PUT."""

    def __init__(self, adapter, key, index, quota, space):
        self.adapter = adapter
        self.client = adapter.client()
        self.bucket = adapter.BUCKET
        self.master = key
        self.prefix = NAMESPACE + derive(key, "catalog").hex()[:24] + "/"
        self.lock = threading.RLock()
        self.stripes = [threading.Lock() for _ in range(64)]
        self.index = sqlite3.connect(index, check_same_thread=False)
        self.index.execute("pragma synchronous=FULL")
        self.index.executescript("""
        create table if not exists config(scope text primary key);
        create table if not exists blocks(id text primary key, bytes integer, wire integer, version text, encrypted text, inserted integer, at integer);
        create table if not exists catalogs(id text primary key, kind text, count integer, bytes integer, at integer);
        """)
        scopes = list(self.index.execute("select scope from config"))
        expected = self.prefix + sha(self.bucket.encode())
        require(not scopes or scopes == [(expected,)], "different archive")
        with self.index:
            self.index.execute("insert or ignore into config values(?)", (expected,))
        self.quota = quota
        self.space = space
        self.last = 0
        self.free = 0
        self.check(0)

    def check(self, amount):
        with self.lock:
            if time.monotonic() - self.last > 900 or self.last == 0:
                usage = self.adapter.inventory()
                require(usage["versioning"] == "Enabled", "versioning disabled")
                self.free = self.quota - usage["used_B"] - self.space
                self.last = time.monotonic()
            require(amount <= self.free, "insufficient reserved capacity")
            self.free -= amount

    def name(self, digest):
        return self.prefix + derive(self.master, "name/" + digest).hex()

    def get(self, ref):
        name = self.name(ref["id"])
        response = self.client.get_object(
            Bucket=self.bucket, Key=name, VersionId=ref["version"]
        )
        body = response["Body"]
        try:
            require(
                response["VersionId"] == ref["version"]
                and response["ContentLength"] == ref["wire"] <= CHUNK + 29,
                "wrong version or size",
            )
            raw = body.read()
        finally:
            body.close()
        require(
            len(raw) == ref["wire"] and sha(raw) == ref["encrypted"], "wire corruption"
        )
        data = unseal(derive(self.master, name), raw, name)
        require(
            sha(data) == ref["id"] and len(data) == ref["bytes"], "plaintext corruption"
        )
        return data

    def put(self, data):
        digest = sha(data)
        name = self.name(digest)
        with self.stripes[int(digest[:2], 16) % len(self.stripes)]:
            with self.lock:
                row = self.index.execute(
                    "select id,bytes,wire,version,encrypted from blocks where id=?",
                    (digest,),
                ).fetchone()
            if row:
                return dict(zip(("id", "bytes", "wire", "version", "encrypted"), row))
            raw = seal(derive(self.master, name), data, name)
            self.check(len(raw))
            wire = sha(raw)
            new = self.adapter.single(name, raw, wire)
            head = self.client.head_object(Bucket=self.bucket, Key=name)
            version = head.get("VersionId")
            require(version and version != "null", "unpinned object")
            if new:
                require(head["Metadata"]["sha256"] == wire, "head changed")
            ref = {
                "id": digest,
                "bytes": len(data),
                "wire": head["ContentLength"],
                "version": version,
                "encrypted": head["Metadata"]["sha256"],
            }
            require(self.get(ref) == data, "failed byte comparison")
            with self.lock, self.index:
                self.index.execute(
                    "insert or ignore into blocks values(?,?,?,?,?,?,?)",
                    (*ref.values(), int(new), time.time_ns()),
                )
                actual = self.index.execute(
                    "select id,bytes,wire,version,encrypted from blocks where id=?",
                    (digest,),
                ).fetchone()
                require(
                    actual == tuple(ref.values()), "concurrent publication mismatch"
                )
            return ref

    def catalog(self, kind, entries, provenance):
        doc = {"schema": 1, "kind": kind, "provenance": provenance, "entries": entries}
        raw = encode(doc)
        ref = self.put(raw)
        with self.lock, self.index:
            self.index.execute(
                "insert or ignore into catalogs values(?,?,?,?,?)",
                (
                    ref["id"],
                    kind,
                    len(entries),
                    sum(x["size"] for x in entries),
                    time.time_ns(),
                ),
            )
        return ref

    def roots(self):
        for row in self.index.execute(
            "select b.id,b.bytes,b.wire,b.version,b.encrypted from blocks b join catalogs c on b.id=c.id order by c.at"
        ):
            yield dict(zip(("id", "bytes", "wire", "version", "encrypted"), row))


def identity(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def archive_batch(vault, paths, pool, source, kind):
    """Stream without writing a local payload copy. Publish only a complete page."""
    pending = collections.deque()
    entries = []
    pack = bytearray()
    slices = []

    def finish():
        future, links = pending.popleft()
        ref = future.result()
        for row, offset, length in links:
            row["chunks"].append([ref, offset, length])

    def submit(data, links):
        pending.append((pool.submit(vault.put, data), links))
        if len(pending) >= 5:
            finish()

    for path, logical, stamp in paths:
        h = hashlib.sha256()
        row = {"path": logical, "size": stamp[2], "mtime_ns": stamp[3], "chunks": []}
        require(path.resolve(strict=True) == path, "path alias")
        with os.fdopen(os.open(path, os.O_NOFOLLOW | os.O_RDONLY), "rb") as f:
            require(identity(os.fstat(f.fileno())) == stamp, "changed source")
            row["mode"] = stat.S_IMODE(os.fstat(f.fileno()).st_mode) & 0o777
            while chunk := f.read(CHUNK):
                h.update(chunk)
                if stamp[2] >= MIB:
                    submit(chunk, [(row, 0, len(chunk))])
                else:
                    if len(pack) + len(chunk) > CHUNK:
                        submit(bytes(pack), slices)
                        pack = bytearray()
                        slices = []
                    slices.append((row, len(pack), len(chunk)))
                    pack.extend(chunk)
            require(
                identity(os.fstat(f.fileno())) == stamp == identity(path.lstat()),
                "mutation",
            )
        row["sha256"] = h.hexdigest()
        entries.append(row)
    if pack:
        submit(bytes(pack), slices)
    while pending:
        finish()
    for row in entries:
        require(sum(x[2] for x in row["chunks"]) == row["size"], "short input")
    return vault.catalog(kind, entries, source), entries


def checkpoint(v):
    """Seal the page directory and return a small, independently pinnable locator."""
    pages = list(v.roots())
    require(pages, "no catalog pages")
    # Keep one immutable page for each 4096 records in large directories.
    branches = [v.put(encode(pages[i : i + 4096])) for i in range(0, len(pages), 4096)]
    ref = v.put(encode({"schema": 1, "branches": branches}))
    tag = hmac.digest(derive(v.master, "locator"), encode(ref), "sha256").hex()
    raw = encode({"root": ref, "mac": tag})
    path = v.prefix + "indexes/" + sha(raw)
    v.check(len(raw))
    v.adapter.single(path, raw, sha(raw))
    version = v.client.head_object(Bucket=v.bucket, Key=path).get("VersionId")
    require(version and version != "null", "locator not versioned")
    locator = {"id": sha(raw), "version": version}
    require(list(directory(v, locator)) == pages, "page directory mismatch")
    return locator


def directory(v, locator):
    name = v.prefix + "indexes/" + locator["id"]
    response = v.client.get_object(
        Bucket=v.bucket, Key=name, VersionId=locator["version"]
    )
    body = response["Body"]
    try:
        require(
            response["VersionId"] == locator["version"]
            and response["ContentLength"] <= 4096,
            "locator version",
        )
        raw = body.read(4097)
    finally:
        body.close()
    require(sha(raw) == locator["id"], "locator identity")
    receipt = json.loads(raw)
    mac = hmac.digest(
        derive(v.master, "locator"), encode(receipt["root"]), "sha256"
    ).hex()
    require(hmac.compare_digest(receipt["mac"], mac), "locator signature")
    root = json.loads(v.get(receipt["root"]))
    require(root["schema"] == 1, "unsupported catalog")
    for branch in root["branches"]:
        yield from json.loads(v.get(branch))


def members(v, pages):
    for ref in pages:
        doc = json.loads(v.get(ref))
        require(doc["schema"] == 1 and doc["provenance"], "missing provenance")
        yield from doc["entries"]


def ticket(v, rows, seconds=900):
    """A trusted broker sends this directly over an authenticated private stream."""
    require(1 <= seconds <= 3600, "grant lifetime")
    rows = list(rows)
    require(rows, "empty selection")
    grants = {}
    for row in rows:
        for ref, _, _ in row["chunks"]:
            digest = ref["id"]
            if digest in grants:
                continue
            name = v.name(digest)
            url = v.client.generate_presigned_url(
                "get_object",
                Params={"Bucket": v.bucket, "Key": name, "VersionId": ref["version"]},
                ExpiresIn=seconds,
            )
            require(url.startswith("https://"), "TLS required")
            grants[digest] = {
                "url": url,
                "name": name,
                "key": base64.b64encode(derive(v.master, name)).decode("ascii"),
            }
    return {
        "schema": 1,
        "expires": int(time.time()) + seconds,
        "entries": rows,
        "grants": grants,
    }


def ingest(v, stream, logical, size, digest, source):
    """Receive one pre-approved, closed export, with no laptop payload spool."""
    require(size >= 0 and source and logical, "export binding")
    h = hashlib.sha256()
    chunks = []
    left = size
    while left:
        data = stream.read(min(CHUNK, left))
        require(data and len(data) <= left, "incomplete export")
        h.update(data)
        chunks.append([v.put(data), 0, len(data)])
        left -= len(data)
    require(not stream.read(1) and h.hexdigest() == digest, "unregistered export")
    return v.catalog(
        "closed-export",
        [
            {
                "path": logical,
                "size": size,
                "sha256": digest,
                "chunks": chunks,
                "mode": 0o600,
            }
        ],
        source,
    )
