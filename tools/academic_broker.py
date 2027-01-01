"""Owner-only broker. A private, trusted adapter supplies the initialized Vault."""

import argparse
import hashlib
import json
import os
import runpy
import stat
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import academic_vault as av
from academic_storage import relative


def private(path):
    s = path.lstat()
    av.require(
        path.is_absolute()
        and path.resolve(strict=True) == path
        and s.st_uid == os.getuid()
        and not s.st_mode & 0o077
        and s.st_nlink == 1
        and stat.S_ISREG(s.st_mode),
        "private file required",
    )
    return path


def selection(v, locator, names):
    prefixes = {relative(n) for n in names}
    found = set()
    chosen = {}
    for row in av.members(v, av.directory(v, locator)):
        path = Path(row["path"])
        matches = {p for p in prefixes if path.is_relative_to(p)}
        if matches:
            relative(row["path"])
            av.require(path not in chosen or chosen[path] == row, "ambiguous revision")
            chosen[path] = row
            found.update(matches)
    av.require(found == prefixes and chosen, "missing selection")
    return list(chosen.values())


def main():
    os.umask(0o077)
    ap = argparse.ArgumentParser()
    ap.add_argument("--adapter", type=Path, required=True)
    ops = ap.add_subparsers(dest="operation", required=True)
    ops.add_parser("checkpoint")
    ops.add_parser("list")
    ops.add_parser("usage")
    p = ops.add_parser("grant")
    p.add_argument("--locator", type=Path, required=True)
    p.add_argument("--select", action="append", required=True)
    p = ops.add_parser("publish")
    p.add_argument("--approval", type=Path, required=True)
    args = ap.parse_args()
    adapter = private(args.adapter)
    av.require(
        adapter.parent.stat().st_uid == os.getuid()
        and not adapter.parent.stat().st_mode & 0o022,
        "unsafe adapter",
    )
    sys.path.insert(0, str(adapter.parent))
    v = runpy.run_path(str(adapter))["connect"]()
    if args.operation == "grant":
        av.require(stat.S_ISFIFO(os.fstat(1).st_mode), "use a pipe")
        rows = selection(v, json.loads(private(args.locator).read_bytes()), args.select)
        doc = av.encode(av.ticket(v, rows))
        av.require(len(doc) <= 32 * av.MIB, "split the selection")
        sys.stdout.buffer.write(doc)
    elif args.operation == "list":
        prefix = v.prefix + "indexes/"
        for page in v.client.get_paginator("list_object_versions").paginate(
            Bucket=v.bucket, Prefix=prefix
        ):
            for row in page.get("Versions", []):
                print(
                    json.dumps(
                        {"id": row["Key"][len(prefix) :], "version": row["VersionId"]}
                    )
                )
    elif args.operation == "usage":
        print(json.dumps(v.adapter.inventory()))
    else:
        if args.operation == "publish":
            doc = json.loads(private(args.approval).read_bytes())
            av.require(
                doc["screened"] is True
                and doc["closed"] is True
                and doc["provenance"]
                and doc["size"] >= 0,
                "only approved closed exports",
            )
            relative(doc["path"])
            incoming = sys.stdin.buffer
            av.require(
                stat.S_ISFIFO(os.fstat(0).st_mode), "pipe from approved exporter"
            )
            blocks = doc["block_sha256"]
            size = doc["size"]
            av.require(
                len(blocks) == (size + av.CHUNK - 1) // av.CHUNK,
                "incomplete digest list",
            )

            # Verify each block against the reviewed export before issuing any PUT.
            class Approved:
                def __init__(self):
                    self.number = 0

                def read(self, n):
                    b = incoming.read(n)
                    if self.number < len(blocks):
                        av.require(
                            len(b) == n
                            and hashlib.sha256(b).hexdigest() == blocks[self.number],
                            "changed export",
                        )
                        self.number += 1
                    return b

            av.ingest(
                v, Approved(), doc["path"], size, doc["sha256"], doc["provenance"]
            )
        print(json.dumps(av.checkpoint(v)))


def redact_error(kind, _value, _traceback):
    # Transport exceptions may contain credentials, signed URLs or research paths.
    print("Private transfer failed", kind.__name__, file=sys.stderr)


if __name__ == "__main__":
    sys.excepthook = redact_error
    try:
        main()
    except (ValueError, OSError, KeyError, TypeError) as exc:
        print("Broker refused the request", type(exc).__name__, file=sys.stderr)
        sys.exit(2)
