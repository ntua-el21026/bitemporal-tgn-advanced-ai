"""Resolve accepted, completed dependencies only. No campaign or provider client."""

import fcntl
import json
import os
from collections import Counter
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from ..design import require
from ..evidence import read, save
from ..journal import Journal, atomic, physical
from ..lineage import digest, fields, numerical_class, pins
from ..retrieval import Controlled, Index, csv_rows, plan, refresh
from . import authority, deadline, transport


def matrix(private):
    """Use only previously indexed, authenticated environment metadata."""
    index = Index.open(private)
    rows = {}
    environments = {}
    for member in sorted(index.roles["diagnosis"]):
        item = index.row(member)
        evidence = {}
        for stage in ("s0", "pcore"):
            loc = item["files"][stage]["environment.json"]
            pin = loc["key"]
            if loc["paths"] and pin not in environments:
                environments[pin] = read(Path(loc["paths"][0]), pin)
            evidence[stage] = pin
        envs = [environments.get(evidence[s]) for s in ("s0", "pcore")]
        runtime = None
        if all(envs):
            require(envs[0] == envs[1], "different CPU replay classes")
            numerical_class(envs[0], "cpu")
            runtime = envs[0]
        rows["/".join(map(str, member))] = {
            "accessible": bool(item["observation"]["accessible"]),
            "required": runtime,
            "environment_keys": evidence,
            "sources": item["sources"],
            "target": index.ids[member],
            "recovery": member in index.roles["recovery"],
        }
    return {
        "members": rows,
        "environments": environments,
        "accessible_builds": dict(
            Counter(
                (r["required"] or {}).get("torch", "unknown")
                for r in rows.values()
                if r["accessible"]
            )
        ),
    }


def recover(source, objects, row, active):
    """Copy one expected digest. A restart validates the durable copy, never overwrites it."""
    key, size = row["key"], row["bytes"]
    pins(key)
    require(type(size) is int and size > 0, "missing length")
    active()
    dest = objects / key[:2] / key
    if dest.exists():
        require(
            dest.is_file() and not dest.is_symlink() and dest.stat().st_size == size,
            "conflicting length",
        )
        with dest.open("rb") as f:
            require(file_digest(f, "sha256").hexdigest() == key, "conflicting import")
        return 0
    src = source / key[:2] / key
    active()
    require(
        src.resolve() == physical(src) and src.is_file() and src.stat().st_size == size,
        "source path or size",
    )
    dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    h = sha256()
    active()
    with src.open("rb") as inp, NamedTemporaryFile(dir=dest.parent) as out:
        if physical(source) != source and (
            transport._mount_id(inp.fileno()) != transport._mount_id(int(source.name))
            or not os.fstatvfs(inp.fileno()).f_flag & os.ST_RDONLY
        ):
            raise RuntimeError("object outside the approved read-only export")
        while True:
            active()
            chunk = inp.read(1 << 20)
            if not chunk:
                break
            h.update(chunk)
            out.write(chunk)
        require(out.tell() == size and h.hexdigest() == key, "source authentication")
        out.flush()
        os.fsync(out.fileno())
        active()
        os.link(out.name, dest)
        fd = os.open(dest.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return size


def _source_id(bound):
    """Match the pinned Linux mount to the planned export without ephemeral mount IDs."""
    number = transport._mount_id(int(bound.name))
    (record,) = [
        line.split()
        for line in Path("/proc/self/mountinfo").read_text().splitlines()
        if line.startswith(f"{number} ")
    ]
    fs = record.index("-") + 1
    return digest([record[3], record[fs], record[fs + 1]])


def stage(private, source, priority, active):
    """Bind new imports and interrupted intents to the same custody authority."""
    from ..campaign import require_clock

    j = Journal(private, "production")
    clock = require_clock(private) if j.namespace == "production" else {}
    active()
    if clock.get("profile") != authority.PROFILE:
        source = source.resolve(strict=True)
        require(
            source.is_dir() and not source.is_relative_to(private),
            "read-only external source",
        )
        return _stage(private, source, priority, active, j, {})
    permit = authority.activation(private / "fleet")
    authority.check_clock(clock, permit)
    authority.controller_ledger(permit, private / "fleet")
    stop, _ = deadline.preparation_window(clock, permit, staging=True)
    custody = authority.custody(permit)
    require(
        source == Path(custody["root"]) and not source.is_relative_to(private),
        "unapproved custody source",
    )

    def within():
        active()
        deadline.check_write()

    with deadline.writes_before(stop), transport.mounted(source, "production") as bound:
        within()
        require(
            os.statvfs(bound).f_flag & os.ST_RDONLY
            and _source_id(bound) == custody["source"],
            "unapproved or writable custody mount",
        )
        return _stage(
            private, bound, priority, within, j, {"activation": clock["activation"]}
        )


def _stage(private, source, priority, active, j, binding):
    """Pin intent before I/O, then resume a member-local refresh even across a torn update."""
    directory = private / "evidence"
    objects = private / "objects"
    with (directory / "import.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        active()
        require(
            not (private / "n04/production/primary/history").exists(),
            "historical edition already fixed",
        )
        require(
            not (directory / "pending-refresh.json").exists(), "finish member refresh"
        )
        index = Index.open(private)
        intent = directory / "pending-import.json"
        if intent.exists():
            raw = intent.read_bytes()
            require(j.sign(raw[32:]) == raw[:32], "changed import intent")
            work = json.loads(raw[32:])
            fields(work, priority=priority, **binding)
        else:
            report = plan(index, csv_rows(directory / "missing.csv"))
            rows = [r for r in report["objects"] if r["priority"] == priority]
            if not rows:
                return {"objects": 0}
            work = {"priority": priority, "rows": rows, **binding}
            data = json.dumps(work).encode()
            atomic(intent, j.sign(data) + data, new=True)
        reader = Controlled(index)
        tasks = {}
        affected = set()
        for row in work["rows"]:
            key = row["key"]
            require(
                row["dependencies"] and row["priority"] == priority, "unscoped object"
            )
            require(reader.stores.sizes[key] == row["bytes"], "archive length")
            for edge in row["dependencies"]:
                member = tuple(edge["member"])
                target = index.ids[member]
                require(
                    target == edge["target"]
                    and index.dependencies(member) == edge["roles"],
                    "membership",
                )
                stage = edge["stage"]
                name = (target, stage)
                if name not in tasks:
                    item = index.row(member)
                    tasks[name] = reader.task(
                        stage,
                        target,
                        member[1] + "/" + member[0],
                        list(item["parents"][stage]),
                    )
                    fields(tasks[name], parents=item["parents"][stage])
                require(
                    tasks[name]["result_artifacts"][edge["item"]] == key,
                    "accepted object",
                )
        transferred = 0
        failures = {}
        for row in work["rows"]:
            active()
            try:
                transferred += recover(source, objects, row, active)
            except (OSError, ValueError) as error:
                active()
                failures[row["key"]] = str(error)
            else:
                affected.update(tuple(e["member"]) for e in row["dependencies"])
        active()
        if affected:
            refresh(index, sorted(affected), [objects], directory / "n02")
        active()
        status = {
            "objects": len(work["rows"]) - len(failures),
            "bytes": transferred,
            "affected": sorted(affected),
            "failures": failures,
        }
        remaining = plan(index, csv_rows(directory / "missing.csv"))
        active()
        save(directory / "retrieval-plan.json", remaining)
        active()
        save(directory / f"import-{priority}.json", status)
        active()
        intent.unlink()
        return status
