"""Portable laptop guard and private, version-pinned remote restore client."""

import argparse
import base64
import hashlib
import http.client
import json
import os
import platform
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent))
from academic_vault import CHUNK, MIB, require, sha, unseal

BUDGET = 500 * MIB
PAYLOAD = (
    ".pt",
    ".pth",
    ".npy",
    ".npz",
    ".sqlite",
    ".sqlite3",
    ".db",
    ".parquet",
    ".safetensors",
    ".pkl",
    ".pickle",
    ".zip",
    ".tar",
    ".gz",
    ".xz",
    ".zst",
    ".whl",
)
ENVIRONMENTS = {".venv", "venv", "site-packages", "conda-meta", "node_modules"}


def relative(value):
    p = Path(value)
    require(
        p.parts
        and not p.is_absolute()
        and ".." not in p.parts
        and p.as_posix() == value
        and "\\" not in value
        and "\0" not in value
        and not any(part.startswith(".") for part in p.parts),
        "unsafe logical path",
    )
    return p


def workspace():
    name = platform.release().lower()
    require(
        os.getenv("NTUA_EXECUTION") == "remote"
        and platform.system() == "Linux"
        and "microsoft" not in name
        and "wsl" not in name
        and not any(k.startswith("WSL_") for k in os.environ)
        and os.getenv("NTUA_EXECUTION_HOST") == socket.gethostname(),
        "remote session required",
    )
    root = Path(os.environ.get("NTUA_WORKSPACE", ""))
    require(
        root.is_absolute()
        and root != Path("/")
        and root.resolve(strict=True) == root
        and root.is_dir()
        and root.stat().st_uid == os.getuid()
        and root.stat().st_mode & 0o077 == 0,
        "private native workspace required",
    )
    return root


def suspect(name, size):
    p = Path(name.lower())
    return (
        size > 4 * MIB
        or str(p).endswith(PAYLOAD)
        or bool(set(p.parts) & ENVIRONMENTS)
        or p.name == "pyvenv.cfg"
    )


def scan(roots):
    # File system allocation, with each inode charged once across all roots.
    seen = set()
    size = files = flagged = envs = 0
    stack = []
    for p in roots:
        require(
            p.is_absolute() and p.parent.resolve() == p.parent,
            "noncanonical inventory root",
        )
        stack.append((p, p.lstat().st_dev))
    while stack:
        p, dev = stack.pop()
        s = p.lstat()
        require(s.st_dev == dev, "mount boundary requires separate accounting")
        ident = (dev, s.st_ino)
        if ident in seen:
            continue
        seen.add(ident)
        size += s.st_blocks * 512
        if stat.S_ISDIR(s.st_mode):
            envs += int(p.name in ENVIRONMENTS)
            stack.extend((child, dev) for child in p.iterdir())
        elif stat.S_ISREG(s.st_mode):
            files += 1
            if ".git" not in p.parts and suspect(p.name, s.st_size):
                flagged += 1
    return {
        "allocated": size,
        "regular": files,
        "suspect_files": flagged,
        "environment_dirs": envs,
    }


def staged():
    names = subprocess.check_output(
        [
            "git",
            "diff",
            "--cached",
            "--name-only",
            "--no-renames",
            "--diff-filter=AMT",
            "-z",
        ]
    ).split(b"\0")
    count = 0
    for raw in names:
        if not raw:
            continue
        name = os.fsdecode(raw)
        size = int(subprocess.check_output(["git", "cat-file", "-s", ":" + name]))
        require(
            not suspect(name, size), "payload, environment or oversized Git addition"
        )
        count += size
    require(count <= BUDGET, "staged blobs exceed combined laptop budget")
    return {"checked_bytes": count}


def fetch(ref, grant):
    url = urlsplit(grant["url"])
    require(
        url.scheme == "https"
        and url.hostname
        and not url.username
        and not url.password
        and not url.fragment
        and ref["version"] not in ("", None, "null")
        and parse_qs(url.query).get("versionId") == [ref["version"]]
        and url.path.endswith("/" + grant["name"]),
        "missing version binding",
    )
    require(0 < ref["wire"] <= CHUNK + 29, "invalid encrypted size")
    client = http.client.HTTPSConnection(url.hostname, url.port or 443, timeout=60)
    try:
        client.request("GET", url.path + "?" + url.query)
        response = client.getresponse()
        require(
            response.status == 200
            and response.getheader("x-amz-version-id") == ref["version"]
            and int(response.getheader("Content-Length", "-1")) == ref["wire"],
            "unverified remote version",
        )
        raw = response.read(ref["wire"] + 1)
    finally:
        client.close()
    require(len(raw) == ref["wire"] and sha(raw) == ref["encrypted"], "wire corruption")
    data = unseal(base64.b64decode(grant["key"], validate=True), raw, grant["name"])
    require(sha(data) == ref["id"] and len(data) == ref["bytes"], "block corruption")
    return data


def verify(path, row):
    s = path.lstat()
    require(
        stat.S_ISREG(s.st_mode)
        and s.st_uid == os.getuid()
        and s.st_nlink == 1
        and s.st_size == row["size"]
        and not s.st_mode & 0o077,
        "cache conflict",
    )
    with path.open("rb") as f:
        require(
            hashlib.file_digest(f, "sha256").hexdigest() == row["sha256"],
            "cache hash mismatch",
        )


def restore(root, manifest, prefixes, limit, reserve):
    require(
        manifest["schema"] == 1 and time.time() < manifest["expires"], "expired grant"
    )
    prefixes = {relative(p) for p in prefixes}
    targets = {}
    hits = set()
    needed = 0
    for row in manifest["entries"]:
        path = relative(row["path"])
        matches = {p for p in prefixes if path.is_relative_to(p)}
        if not matches:
            continue
        hits.update(matches)
        dst = root / path
        require(
            dst.resolve() == dst and dst not in targets and row["size"] >= 0,
            "target conflict",
        )
        targets[dst] = row
        if not dst.exists():
            needed += row["size"]
    require(hits == prefixes and targets, "missing selection")
    require(
        limit > 0
        and reserve >= 0
        and scan([root])["allocated"] + needed + 4096 * len(targets) <= limit
        and shutil.disk_usage(root).free >= needed + reserve,
        "workspace capacity",
    )
    reused = written = 0
    last = None
    for dst, row in targets.items():
        require(
            not any(
                Path(str(dst) + ext).exists() for ext in ("-wal", "-shm", "-journal")
            ),
            "active database",
        )
        if dst.exists():
            verify(dst, row)
            reused += row["size"]
            continue
        dst.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(
            dst.resolve() == dst and dst.parent.stat().st_dev == root.stat().st_dev,
            "target alias",
        )
        # A private temporary inode is exposed only after whole-file verification.
        with tempfile.TemporaryDirectory(
            dir=dst.parent, prefix=".ntua-restore-"
        ) as tmp:
            out = Path(tmp) / "data"
            h = hashlib.sha256()
            with out.open("xb") as f:
                os.fchmod(f.fileno(), 0o600)
                for ref, start, count in row["chunks"]:
                    require(
                        time.time() < manifest["expires"],
                        "grant expired during transfer",
                    )
                    if last != ref:
                        block = fetch(ref, manifest["grants"][ref["id"]])
                        last = ref
                    require(
                        0 <= start < start + count <= len(block)
                        and f.tell() + count <= row["size"],
                        "invalid extent",
                    )
                    b = block[start : start + count]
                    h.update(b)
                    f.write(b)
                require(
                    f.tell() == row["size"] and h.hexdigest() == row["sha256"],
                    "file mismatch",
                )
                f.flush()
                os.fsync(f.fileno())
                os.fchmod(f.fileno(), 0o400)
            os.link(out, dst, follow_symlinks=False)
        verify(dst, row)
        written += row["size"]
    return {"files": len(targets), "materialized": written, "reused": reused}


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    for op in ("guard", "audit"):
        p = sub.add_parser(op)
        p.add_argument("--root", type=Path, action="append", default=[])
        p.add_argument("--inventory", type=Path)
        p.add_argument("--external-bytes", type=int, default=0)
        p.add_argument("--planned-bytes", type=int, default=0)
    sub.add_parser("staged")
    sub.add_parser("status")
    p = sub.add_parser("restore")
    p.add_argument("--manifest", required=True)
    p.add_argument("--digest")
    p.add_argument("--select", action="append", required=True)
    p = sub.add_parser("run")
    p.add_argument("--scratch-bytes", type=int, required=True)
    p.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    os.umask(0o077)
    if args.cmd in ("guard", "audit"):
        roots = args.root
        if args.inventory:
            roots.extend(
                Path(line) for line in args.inventory.read_text().splitlines() if line
            )
        require(
            roots and min(args.external_bytes, args.planned_bytes) >= 0,
            "supply complete inventory",
        )
        report = scan(roots)
        total = report["allocated"] + args.external_bytes
        ok = (
            total + args.planned_bytes <= BUDGET
            and not report["suspect_files"]
            and not report["environment_dirs"]
        )
        print(json.dumps(dict(**report, combined=total, budget=BUDGET, allowed=ok)))
        return 2 if args.cmd == "guard" and not ok else 0
    if args.cmd == "staged":
        print(json.dumps(staged()))
        return 0
    base = workspace()
    limit = int(os.environ["NTUA_CACHE_LIMIT_BYTES"])
    reserve = int(os.environ.get("NTUA_FREE_RESERVE_BYTES", str(1024 * MIB)))
    require(limit > 0 and reserve >= 0, "capacity settings")
    if args.cmd == "status":
        report = dict(
            **scan([base]),
            free=shutil.disk_usage(base).free,
            limit=limit,
            reserve=reserve,
        )
    elif args.cmd == "restore":
        if args.manifest == "-":
            require(not sys.stdin.isatty(), "use authenticated stdin")
            data = sys.stdin.buffer.read(32 * MIB + 1)
        else:
            p = Path(args.manifest)
            require(
                p.is_file()
                and p.lstat().st_size <= 32 * MIB
                and not p.is_symlink()
                and p.stat().st_uid == os.getuid()
                and not p.stat().st_mode & 0o077,
                "manifest permissions",
            )
            data = p.read_bytes()
            require(args.digest == sha(data), "missing grant digest")
        require(len(data) <= 32 * MIB, "split the selection")
        report = restore(base, json.loads(data), args.select, limit, reserve)
    else:
        cmd = args.command
        if cmd[:1] == ["--"]:
            cmd = cmd[1:]
        require(
            cmd and Path.cwd().is_relative_to(base) and args.scratch_bytes >= 0,
            "remote command scope",
        )
        require(
            shutil.disk_usage(base).free >= reserve + args.scratch_bytes
            and scan([base])["allocated"] + args.scratch_bytes <= limit,
            "insufficient scratch",
        )
        with tempfile.TemporaryDirectory(dir=base, prefix=".ntua-task-") as temp:
            return subprocess.run(
                cmd,
                env=dict(
                    os.environ,
                    TMPDIR=temp,
                    TEMP=temp,
                    TMP=temp,
                    XDG_CACHE_HOME=temp,
                    PYTHONDONTWRITEBYTECODE="1",
                ),
                check=False,
            ).returncode
    print(json.dumps(report))
    return 0


def redact_error(kind, _value, _traceback):
    # Transport exceptions may contain credentials, signed URLs or research paths.
    print("Private transfer failed", kind.__name__, file=sys.stderr)


if __name__ == "__main__":
    sys.excepthook = redact_error
    try:
        sys.exit(main())
    except (ValueError, OSError, KeyError, TypeError) as exc:
        # Never serialize presigned URLs, request metadata, or input data.
        print("Storage command failed:", type(exc).__name__, file=sys.stderr)
        sys.exit(2)
