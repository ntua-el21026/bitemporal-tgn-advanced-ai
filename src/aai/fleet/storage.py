"""Physical allocation and conservative admission charges in bytes."""

import os
import stat
from collections import Counter
from pathlib import Path

from ..design import require


def inventory(roots, *, exclude=()):
    """One local snapshot. Include metadata files and count each allocated inode once."""
    seen = set()
    totals = Counter()

    def visit(path, label, info=None):
        if path in exclude:
            return
        s = info if info is not None else path.lstat()
        require(
            stat.S_ISDIR(s.st_mode) or stat.S_ISREG(s.st_mode), "unknown storage object"
        )
        inode = (s.st_dev, s.st_ino)
        if inode in seen:
            totals["aliases"] += 1
            return
        seen.add(inode)
        amount = s.st_blocks * 512
        totals["allocated"] += amount
        totals[label] += amount
        if stat.S_ISDIR(s.st_mode):
            with os.scandir(path) as items:
                for item in items:
                    visit(Path(item.path), label, item.stat(follow_symlinks=False))
        else:
            totals["files"] += 1
            totals["logical"] += s.st_size

    for label, root in roots.items():
        visit(root, label)
    return dict(totals)


def charge(slot, t):
    """Per-grant upper bounds include transfer, temporary writes and readback."""
    env = slot["envelopes"][t["profile"]]
    result = {}
    for volume in ("worker", "controller"):
        amounts = env[volume]
        require(
            set(amounts) == {"retained", "temporary"}
            and all(type(n) is int and n > 0 for n in amounts.values()),
            "missing byte bound",
        )
        result[slot["boot"] if volume == "worker" else "controller"] = amounts
    require(sum(env["worker"].values()) <= env["scratch"], "worker scratch bound")
    return result


def check(limits, previous, concurrent):
    """Prior allocations stay charged. Active and new copies can all overlap."""
    retained = Counter(previous)
    temporary = Counter()
    for reservation in concurrent:
        for host, amounts in reservation.items():
            retained[host] += amounts["retained"]
            temporary[host] += amounts["temporary"]
    peaks = {}
    for host in retained.keys() | temporary.keys():
        row = limits[host]
        require(
            all(
                type(row[k]) is int and row[k] >= 0
                for k in ("initial", "protected", "limit")
            ),
            "physical byte limits",
        )
        peak = row["initial"] + row["protected"] + retained[host] + temporary[host]
        require(
            peak <= row["limit"], "retained storage or transient peak exceeds limit"
        )
        peaks[host] = {
            "peak": peak,
            "retained": retained[host],
            "temporary": temporary[host],
        }
    return peaks


def available(root):
    fs = os.statvfs(root)
    return fs.f_bavail * fs.f_frsize


def sample(root, *, lane=False):
    """Measure only the local scope. The controller owns the notice export."""
    from time import time_ns

    at = time_ns()
    report = inventory({"local": root}, exclude=(root / "notice",) if lane else ())
    return dict(report, at=at, free=available(root), device=root.stat().st_dev)


def physical(limits, volumes, concurrent, reserve):
    """Reserve unfinished and ambiguous work independently of measured storage.

    The initial allocation is a floor. Free blocks already exclude existing
    files, so only outstanding writes and protected capacity reduce free space.
    """
    retained = {}
    require(type(reserve) is int and reserve > 0, "missing free space reserve")
    for host, row in volumes.items():
        require(
            all(
                type(row[k]) is int and row[k] >= 0
                for k in ("allocated", "free", "ambiguous")
            ),
            "physical sample",
        )
        retained[host] = (
            max(0, row["allocated"] - limits[host]["initial"]) + row["ambiguous"]
        )
    require(all(set(r) <= volumes.keys() for r in concurrent), "unmeasured volume")
    peaks = check(limits, retained, concurrent)
    for host, peak in peaks.items():
        row = volumes[host]
        pending = peak["retained"] - retained[host] + peak["temporary"]
        required = limits[host]["protected"] + row["ambiguous"] + pending + reserve
        require(row["free"] >= required, "free blocks below protected peak")
        require(
            peak["peak"] + reserve <= limits[host]["limit"],
            "physical reserve exhausted",
        )
        peak.update(
            measured=row["allocated"],
            outstanding=pending,
            ambiguous=row["ambiguous"],
            free_after=row["free"] - required,
        )
    return peaks
