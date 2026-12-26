"""One matched generated comparison. Run as a script with a fresh private directory."""

import json
import resource
import subprocess
import sys
import time
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from aai.design import read_design, require
from aai.journal import Journal, atomic, encode, private_dir
from aai.lineage import digest

KEY = "collegemsg/M1/27611:original:independent/lower:7614:-"


def measure(root, mode):
    from aai.admission import generated
    from aai.operators import Frozen
    from aai.worker import Worker

    case = generated("M1", "collegemsg")
    j = Journal(root, "development", mode != "resume")
    w = Worker(read_design(), case, j, simple=mode == "simple")
    u = w.units[KEY]
    # Both variants pay for the same immutable input, including a complete
    # warm installation, even though the fixture is reproducible from code.
    operands = encode([case.decision, case.catalog, [asdict(e) for e in case.events]])
    if mode != "resume":
        atomic(root / "projection", operands, new=True)
        atomic(root / "initial", case.op.dump(), new=True)
    require(
        (root / "projection").read_bytes() == operands
        and case.op.resume((root / "initial").read_bytes()).identity()
        == case.op.identity(),
        "member dependency",
    )
    steps = 0
    original = Frozen.step

    def counted(self, *args, **kwargs):
        nonlocal steps
        steps += 1
        return original(self, *args, **kwargs)

    sizes = []
    save = j.save

    def saving(*args, **kwargs):
        pin = save(*args, **kwargs)
        sizes.append(j.path(*args[:2]).stat().st_size)
        return pin

    start = time.perf_counter_ns()
    with patch.object(Frozen, "step", counted), patch.object(j, "save", saving):
        if mode != "resume":
            for key in u.parents:
                w.execute(w.units[key])
        w.execute(u, limit=2 if mode == "pause" else None)
        series = w.read(u, partial=mode == "pause")
    elapsed = time.perf_counter_ns() - start
    pending = series.boundaries[12]["cursor"]
    ids = pending["processed"]
    require(
        pending["pending"] and len(ids) < max(ids) - 6, "pending with an interior hole"
    )
    native = j.load(u, 12)[0]["post"]["probe"]["arms"]["D"]["state"]
    require(
        any(any(i > 0 for i in row.get("messages", ())) for row in native.values()),
        "native pending",
    )
    result = {
        "mode": mode,
        "applications": steps,
        "elapsed_ns": elapsed,
        "max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "group_bytes": sizes,
        "depths": w.depths,
        "bytes": sum(p.stat().st_size for p in root.rglob("*") if p.is_file()),
        "pending": len(pending["pending"]),
        "holes": max(ids) - 6 - len(ids),
        "operands": [
            digest(
                {
                    k: v
                    for k, v in j.load(u, g)[0].items()
                    if k
                    in {"pre", "post", "boundary", "exposure", "midpoint", "terminal"}
                }
            )
            for g in series.pins
        ],
    }
    if mode == "resume":
        require(w.depths == [1], "bounded replay")
        path = j.path(u, 0)
        data = path.read_bytes()
        try:
            atomic(path, data[:-1] + bytes([data[-1] ^ 1]))
            try:
                j.load(u, 12)
            except ValueError as exc:
                require("authentication" in str(exc), "unexpected rejection")
                result["changed_dependency_rejected"] = True
            else:
                raise AssertionError("changed base")
        finally:
            atomic(path, data)
    return result


def compare(root):
    reports = []
    for mode in ("simple", "pause", "resume"):
        target = root / ("simple" if mode == "simple" else "bounded")
        if mode != "resume":
            target.mkdir(mode=0o700)
        reports.append(
            json.loads(
                subprocess.check_output([sys.executable, __file__, str(target), mode])
            )
        )
    a, b, c = reports
    require(
        a["operands"] == c["operands"] and a["operands"][:2] == b["operands"],
        "continued evidence",
    )
    return reports


if __name__ == "__main__":
    root = private_dir(Path(sys.argv[1]))
    print(
        json.dumps(
            compare(root) if len(sys.argv) == 2 else measure(root, sys.argv[2]),
            indent=2,
        )
    )
