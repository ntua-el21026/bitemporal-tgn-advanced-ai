"""Physical allocation and conservative admission charges in bytes."""

import os
import stat
from collections import Counter
from pathlib import Path

from ..design import require


def inventory(roots):
    """One local snapshot. Include metadata files and count each allocated inode once."""
    seen = set()
    totals = Counter()

    def visit(path, label):
        s = path.lstat()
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
                    visit(Path(item.path), label)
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
