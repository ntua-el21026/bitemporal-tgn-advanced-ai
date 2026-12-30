"""Physical allocation and conservative admission charges in bytes."""

import ctypes
import os
import stat
import struct
import weakref
from collections import Counter
from pathlib import Path

from ..design import require


def inventory(roots, *, exclude=(), observe=None):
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
        if observe is not None:
            observe(path, s)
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


class Volume:
    """Track local directory changes while the controller owns the writer lock.

    The durable journal uses publish-by-rename. Watch regular hard links as
    well as directories so writes through other names also invalidate a cut.
    On a lost event, subtree move or unsupported backend, discard the index.
    """

    _event = struct.Struct("iIII")
    # MODIFY, ATTRIB, CLOSE_WRITE, MOVED_FROM/TO, CREATE, DELETE and SELF.
    _watch = 0xFCE
    _lost = 0xFC00  # DELETE_SELF, MOVE_SELF, UNMOUNT, OVERFLOW or IGNORED
    _directory = 0x40000000

    def __init__(self, root):
        from ..recovery.host import _mount
        from .events import Changes

        if _mount(root)["filesystem"] not in ("ext4", "xfs", "tmpfs"):
            raise OSError("fresh inventory required on this filesystem")
        self.root = root
        self.device = root.stat().st_dev
        self.changes = Changes()
        self.close = weakref.finalize(self, self.changes.close)
        self.watches = {}
        self.paths = {}
        self.links = Counter()
        self.sizes = {}
        self.totals = Counter()

    def _record(self, path, info):
        directory = stat.S_ISDIR(info.st_mode)
        require(directory or stat.S_ISREG(info.st_mode), "unknown storage object")
        if info.st_dev != self.device:
            raise OSError("secondary volume requires a fresh inventory")
        inode = (info.st_dev, info.st_ino)
        if directory or info.st_nlink > 1:
            wd = self.changes.lib.inotify_add_watch(
                self.changes.fd, os.fsencode(path), self._watch
            )
            if wd < 0:
                raise OSError(ctypes.get_errno(), "volume watch")
            if wd in self.watches and self.watches[wd] != path:
                if directory:
                    raise OSError("aliased directory")
                if self.paths.get(self.watches[wd]) != inode:
                    self.watches[wd] = path
            else:
                self.watches[wd] = path

        if self.links[inode]:
            self.totals["aliases"] += 1
            self.totals.subtract(self.sizes[inode])
        self.paths[path] = inode
        self.links[inode] += 1
        size = info.st_blocks * 512
        row = {"local": size, "allocated": size}
        if not directory:
            row.update(files=1, logical=info.st_size)
        self.sizes[inode] = row
        self.totals.update(row)

    def _events(self):
        changed = set()
        for _ in range(32):
            try:
                payload = os.read(self.changes.fd, 65536)
            except BlockingIOError:
                return changed
            pos = 0
            while pos < len(payload):
                wd, mask, _, size = self._event.unpack_from(payload, pos)
                pos += self._event.size
                if (
                    mask & self._lost
                    or mask & self._directory
                    and mask & 0x2C0
                    or wd not in self.watches
                ):
                    raise OSError("ambiguous volume change")
                path = self.watches[wd]
                changed.add(path)
                if size:
                    name = os.fsdecode(payload[pos : pos + size].rstrip(b"\0"))
                    changed.add(path / name)
                pos += size
        raise OSError("continuous volume activity")

    def _refresh(self, path):
        old = self.paths.pop(path, None)
        if old is not None:
            self.links[old] -= 1
            if self.links[old]:
                self.totals["aliases"] -= 1
            else:
                self.totals.subtract(self.sizes.pop(old))
                del self.links[old]
        try:
            info = path.lstat()
        except FileNotFoundError:
            info = None
        if (
            old
            and self.links[old]
            and (info is None or (info.st_dev, info.st_ino) != old)
        ):
            raise OSError("hard link changed names")
        if info is not None:
            if old is None and stat.S_ISDIR(info.st_mode):
                inventory({"local": path}, observe=self._record)
            else:
                self._record(path, info)

    def snapshot(self, mutable=()):
        initial = not self.paths
        if initial:
            baseline = inventory({"local": self.root}, observe=self._record)
            if self.totals != Counter(baseline):
                raise OSError("unstable volume baseline")
        updated = 0
        # A concurrent publication during observation must be reflected in
        # the same cut. A continuously changing root requires a fresh walk.
        for attempt in range(3):
            changes = self._events()
            # Memory-mapped SQLite changes need not emit a directory event.
            if not initial and not attempt:
                changes.update(mutable)
            if not changes:
                return dict(self.totals), initial, updated
            updated += len(changes)
            # Retire a rename's old path before indexing its new name. Adding
            # the destination first makes a single inode look hard-linked.
            for path in sorted(changes, key=lambda p: p not in self.paths):
                self._refresh(path)
        raise OSError("unstable volume cut")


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


def recovery_balance(doc):
    """Use a signed, drained diagnosis inventory once, preserving later charges."""
    from ..lineage import digest, fields, pins

    cut = doc["cut"]
    limits = doc["storage"]
    report = limits["controller"]["settlement"]
    nominal = cut["diagnostic_nominal"]
    fields(cut, settlement=digest(report))
    pins(cut["assessment"], report["inventory"])
    fields(report, assessment=cut["assessment"], nominal=nominal)
    active = {"controller", *(s["boot"] for s in doc["slots"].values())}
    require(
        "bounded" in doc
        and doc["scope"]["stage"] == "recovery"
        and 0 < report["at"] <= doc["issued_ns"]
        and active == limits.keys()
        and nominal.keys() | active == report["volumes"].keys(),
        "incomplete recovery storage baseline",
    )
    for boot, volume in report["volumes"].items():
        require(
            all(
                type(volume[k]) is int and volume[k] >= 0 for k in ("allocated", "free")
            )
            and (
                boot not in active
                or (
                    limits[boot]["initial"] >= volume["allocated"]
                    and limits[boot]["limit"] <= volume["allocated"] + volume["free"]
                )
            ),
            "unfunded storage baseline",
        )
    # Drained, separately accounted volumes cannot supply new reservations.
    # A missing boot or later write on such a volume is an accounting error.
    result = {}
    require(nominal.keys() <= cut["retained"].keys(), "missing nominal storage")
    for boot, total in cut["retained"].items():
        extra = total - nominal.get(boot, 0)
        require(extra >= 0 and (boot in active or extra == 0), "unsettled write")
        if boot in active:
            result[boot] = extra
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
