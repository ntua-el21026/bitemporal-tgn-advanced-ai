"""One private before/after comparison on the same generated isolated requests.

The parent journal is created once. Its immutable operands and identity are
shared locally. Each measurement starts a fresh CPU interpreter. Use a new
empty owner-only directory outside the repository.
"""

import json
import resource
import subprocess
import sys
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from aai import acquire
from aai.design import read_design, require
from aai.journal import Journal, atomic, encode, private_dir
from aai.lineage import digest

KEY = "collegemsg/M1/27611:isolated:independent/lower:7615:-"
POSITIONS = (5, 6, 7, 8, 13, 14, 15, 16, 17, 21, 22, 23)


def _bytes(root):
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def _inventory(study):
    original = {r["group_index"] for r in study.primary if r["dataset"] == "collegemsg"}
    added = [
        r["group_index"] for r in study.extension if r["group_index"] not in original
    ]
    distance = {d: sum(max(0, g - max(0, d - 1)) for g in added) for d in (0, 67, 306)}
    return {
        "children": len(added),
        "B": distance,
        "CH": 2 * 110 * distance[0],
        "five_replays": 2 * 110 * distance[0]
        + 3 * (10 * distance[0] + 50 * distance[67] + 50 * distance[306]),
    }


def _operands(j, u, series):
    for g, pin in series.pins.items():
        rec, _, actual = j.load(u, g)
        require(pin == actual, "lost result")
        yield digest({k: v for k, v in rec.items() if k not in ("attempt", "work_ns")})


def _io():
    data = Path("/proc/self/io").read_text()
    return {
        k: int(v)
        for k, v in (line.split(":") for line in data.splitlines())
        if k in ("rchar", "wchar", "read_bytes", "write_bytes")
    }


def _measure(root, mode):
    from aai.admission import generated
    from aai.operators import Frozen
    from aai.worker import Worker

    study = read_design()
    case = generated("M1", "collegemsg")
    j = Journal(root, "development", mode == "prepare")
    opt = mode != "reviewed"
    w = Worker(
        study,
        case,
        j,
        batch=opt,
        prefixes=opt,
        layouts=opt,
        warm_words=opt,
        fast_fork=opt,
    )
    unit = w.units[KEY]
    parent = w.units[unit.parents[0]]
    inputs = encode([case.decision, case.catalog, [asdict(e) for e in case.events]])
    if mode == "prepare":
        atomic(root / "projection", inputs, new=True)
        atomic(root / "initial", case.op.dump(), new=True)
        for key in parent.parents:
            w.execute(w.units[key])
        w.execute(parent)
        return {
            "support": _inventory(study),
            "version": w.version,
            "member": case.key,
            "dependencies_bytes": _bytes(root),
        }
    require(
        (root / "projection").read_bytes() == inputs
        and case.op.resume((root / "initial").read_bytes()).identity()
        == case.op.identity(),
        "member dependency",
    )
    counts = Counter()
    applications = Counter()
    distances = defaultdict(list)
    calls = Counter()
    current = "child"
    arm = "D and twin"

    @contextmanager
    def scope(role):
        nonlocal current
        previous = current
        current = role
        try:
            yield
        finally:
            current = previous

    def counted(self, *args, **kwargs):
        applications[current + " " + arm] += 1
        return step(self, *args, **kwargs)

    def visit(case, canonical, name, phase, tick, events):
        nonlocal arm
        previous = arm
        arm = phase + " " + name if current == "child" else name
        key = current + " " + arm
        before = applications[key]
        calls[key] += 1
        try:
            return prepare(case, canonical, name, phase, tick, events)
        finally:
            distances[key].append(applications[key] - before)
            arm = previous

    def verify(*args, **kwargs):
        with scope("successor" if current == "child" else current):
            return successor(*args, **kwargs)

    def restore(*args, **kwargs):
        with scope("parent"):
            counts["opened"] += 1
            return opening(*args, **kwargs)

    def loaded(*args, **kwargs):
        counts["journal_loads"] += 1
        return load(*args, **kwargs)

    def content(path):
        result = read(path)
        if path.is_relative_to(j.base):
            counts["journal_payload_bytes_read"] += len(result)
        return result

    def score_query(self, *args, **kwargs):
        counts["scores"] += 1
        return score(self, *args, **kwargs)

    step, score = Frozen.step, Frozen.score
    prepare, successor = acquire._canonical, acquire.check_successor
    opening, load, read = w._open, j.load, Path.read_bytes
    start_io = _io()
    with (
        patch.object(Frozen, "step", counted),
        patch.object(Frozen, "score", score_query),
        patch.object(acquire, "_canonical", visit),
        patch.object(acquire, "check_successor", verify),
        patch.object(w, "_open", restore),
        patch.object(j, "load", loaded),
        patch.object(Path, "read_bytes", content),
    ):
        cpu = time.process_time_ns()
        start = time.monotonic_ns()
        require(w.execute(unit, POSITIONS) == len(POSITIONS), "child count")
        written = time.monotonic_ns()
        series = w.read(unit, partial=True)
        end = time.monotonic_ns()
        used = time.process_time_ns() - cpu
    io = {k: v - start_io[k] for k, v in _io().items()}
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    require(tuple(series.pins) == POSITIONS, "readback support")
    operands = list(_operands(j, unit, series))
    result = {
        "mode": mode,
        "member": case.key,
        "version": w.version,
        "positions": POSITIONS,
        "applications": sum(applications.values()),
        "by_arm": dict(applications),
        "calls": dict(calls),
        "replay_distance": dict(distances),
        "restore_groups": w.depths,
        "metrics": dict(w.metrics),
        "observed": dict(counts),
        "elapsed_ns": end - start,
        "acquisition_ns": written - start,
        "readback_ns": end - written,
        "process_cpu_ns": used,
        "process_peak_kib": rss,
        "io": io,
        "journal_increment_bytes": _bytes(j.folder(unit)),
        "transferred_bytes": 0,
        "operands": operands,
    }
    if mode == "reviewed":
        # Preserve these observations. The next process reopens the same parent.
        j.folder(unit).rename(root / "reviewed")
    return result


def compare(root):
    require(not any(root.iterdir()), "empty private comparison directory required")

    def fresh(mode):
        return json.loads(
            subprocess.check_output([sys.executable, "-B", __file__, str(root), mode])
        )

    setup = fresh("prepare")
    before = fresh("reviewed")
    after = fresh("optimized")
    for k in ("member", "version"):
        require(before[k] == after[k] == setup[k], "different producer or predictor")
    require(
        before["operands"] == after["operands"]
        and before["positions"] == after["positions"],
        "changed scientific observations",
    )
    require(
        after["applications"] < before["applications"]
        and after["metrics"]["post_CA_incompatible"] > 0
        and after["metrics"]["pre_CH_incompatible"] > 0
        and after["metrics"]["prefix_owners_released"] > 0,
        "missing insertion, changed H, eviction or savings",
    )
    data = {
        "scope": "generated isolated development only",
        "setup": setup,
        "reviewed": before,
        "optimized": after,
        "equality": True,
    }
    atomic(root / "measurements.json", json.dumps(data, indent=2).encode(), new=True)
    return data


if __name__ == "__main__":
    root = private_dir(Path(sys.argv[1]))
    print(
        json.dumps(compare(root) if len(sys.argv) == 2 else _measure(root, sys.argv[2]))
    )
