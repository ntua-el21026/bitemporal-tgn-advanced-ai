"""Bounded N03 execution within a single authenticated predecessor interval.

The register is authoritative. The partition describes work, never permission.
A package may finish early after any child. Every child keeps its own original
task ID, generation, attempt and independently readable group packet.
"""

from bisect import bisect_left
from dataclasses import asdict, dataclass
from itertools import groupby
from resource import RUSAGE_SELF, getrusage
from time import time_ns

from .. import acquire
from ..admission import verify_case
from ..canonical import discard
from ..design import require
from ..lineage import digest
from ..prefixes import Prefixes
from ..progress import attempts, claims
from ..recovery.host import shared
from ..worker import _Batch, _Layouts
from . import storage
from .deadline import writes_before


@dataclass(frozen=True)
class Batch:
    key: str
    generation: int
    # (physical timestamp group, number of original offered requests)
    positions: tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class Package:
    member: str
    unit: str
    parent: str
    predecessor: int | None
    successor: int | None
    batches: tuple[Batch, ...]

    def pieces(self, width=2):
        """The inner boundary is for load balancing, never a new study ID."""
        require(type(width) is int and width in (1, 2, 4, 8), "illegal split")
        for b in self.batches:
            for i in range(0, len(b.positions), width):
                yield Batch(b.key, b.generation, b.positions[i : i + width])

    def split(self, width=2):
        """Make disjoint sibling jobs for independent owners before dispatch."""
        for b in self.pieces(width):
            yield Package(
                self.member,
                self.unit,
                self.parent,
                self.predecessor,
                self.successor,
                (b,),
            )


def partition(tasks, generations, queries, *, width=4, remaining=None):
    """Use only the supplied dispatch view. Never mutate the scientific graph.

    A generation may have a pinned subset of remaining children. Its original
    identity survives even if its first group was previously committed.
    """
    require(type(width) is int and width in (1, 2, 4), "resident batch count")
    require(generations.keys() <= tasks.keys(), "unknown owner")
    remaining = {} if remaining is None else remaining
    require(remaining.keys() <= generations.keys(), "unowned suffix")
    intervals = {}
    seen = set()
    for key, t in tasks.items():
        if key not in generations:
            continue
        gen = generations[key]
        require(
            type(gen) is int
            and gen > 0
            and not t["exclusive"]
            and t["family"] == "isolated"
            and t["key"] == key,
            "non-isolated or unversioned package",
        )
        (parent,) = t["parents"]
        p = tasks[parent]
        calendar = p["groups"]
        groups = tuple(t["groups"])
        require(
            p["member"] == t["member"]
            and p["family"] in ("original", "controls")
            and list(calendar) == sorted(set(calendar))
            and 0 < len(groups) <= 8
            and tuple(sorted(set(groups))) == groups
            and key == f"{t['unit']}#{groups[0]}",
            "original batch identity",
        )
        cut = bisect_left(calendar, groups[0])
        before = calendar[cut - 1] if cut else None
        after = calendar[cut] if cut < len(calendar) else None
        scope = t["member"], t["unit"], parent, before, after
        ids = tuple(remaining.get(key, groups))
        require(
            ids
            and ids == tuple(g for g in groups if g in ids)
            and all(bisect_left(calendar, g) == cut and g != after for g in groups),
            "crossed predecessor or invented child",
        )
        require(all(type(queries[g]) is int and queries[g] > 0 for g in ids), "layout")
        for g in ids:
            owner = t["unit"], g
            require(owner not in seen, "overlapping child ownership")
            seen.add(owner)
        intervals.setdefault(scope, []).append(
            Batch(key, gen, tuple((g, queries[g]) for g in ids))
        )
    for scope, rows in intervals.items():
        rows.sort(key=lambda b: b.positions[0][0])
        for i in range(0, len(rows), width):
            yield Package(*scope, tuple(rows[i : i + width]))


@dataclass(frozen=True)
class Limits:
    """Absolute authorized deadlines and conservative, non-amortized bounds."""

    lease_ns: int
    stop_ns: int
    collect_ns: int
    reserve_ns: int
    child_ns: int
    memory: int
    child_memory: int
    retained: int
    packet: int
    temporary: int
    queries: int

    def stop(self):
        require(
            all(type(v) is int and v > 0 for v in vars(self).values())
            and self.stop_ns < self.collect_ns
            and self.temporary >= self.packet
            and self.packet % 4096 == 0,
            "invalid package limits",
        )
        return min(self.lease_ns, self.stop_ns, self.collect_ns - self.reserve_ns)


def reservation(package, tasks, slot, limits, queries):
    """Charge all original envelopes once, before detaching internal pieces.

    Splits to separate lanes need independent reservations. Concurrency never
    receives a discount for anticipated reuse, compression or early success.
    """
    limits.stop()
    generations = {b.key: b.generation for b in package.batches}
    remaining = {b.key: tuple(g for g, _ in b.positions) for b in package.batches}
    obligations = partition(tasks, generations, queries, remaining=remaining)
    require(
        list(obligations) == [package]
        and slot["members"].get(package.member) == slot["runtime"]
        and not slot["held"]
        and limits.collect_ns <= slot["until_ns"]
        and limits.memory <= slot["memory"],
        "ineligible package placement",
    )
    costs = [storage.charge(slot, tasks[b.key]) for b in package.batches]
    total = {
        host: {
            key: sum(c[host][key] for c in costs) for key in ("retained", "temporary")
        }
        for host in (slot["boot"], "controller")
    }
    worker = total[slot["boot"]]
    require(
        sum(worker.values()) <= slot["scratch"]
        and limits.retained <= worker["retained"]
        and limits.temporary <= worker["temporary"],
        "unreserved package storage",
    )
    return total


def _check(worker, package):
    """Resolve the actual interval against the resident's own study and inputs."""
    u = worker.units[package.unit]
    require(
        worker.journal.namespace == "development"
        and u.family == "isolated"
        and worker.batch
        and not worker.simple
        and worker.prefixes
        and u.member == package.member
        and u.parents == (package.parent,)
        and 0 < len(package.batches) <= 4,
        "ineligible package",
    )
    verify_case(worker.case)
    frame = worker.frame(u)
    original = worker.frame(worker.units[package.parent])
    schedule = original.positions
    ids = {}
    for cut, values in groupby(frame.positions, lambda g: bisect_left(schedule, g)):
        ordered = tuple(values)
        for i in range(0, len(ordered), 8):
            ids[f"{u.key}#{ordered[i]}"] = ordered[i : i + 8]
    require(
        len({b.key for b in package.batches}) == len(package.batches), "duplicate ID"
    )
    last = -1
    for b in package.batches:
        require(
            b.key in ids
            and type(b.generation) is int
            and b.generation > 0
            and b.positions,
            "unregistered assignment",
        )
        for g, count in b.positions:
            require(
                type(g) is int
                and g in ids[b.key]
                and g > last
                and type(count) is int
                and count == len(frame.groups[g]),
                "changed child or request denominator",
            )
            cut = bisect_left(schedule, g)
            require(
                (schedule[cut - 1] if cut else None) == package.predecessor
                and (schedule[cut] if cut < len(schedule) else None)
                == package.successor,
                "wrong interval",
            )
            last = g
    return u, frame, original


@dataclass(frozen=True)
class Binding:
    """Input pins from the independent placement and accepted parent."""

    version: str
    admission: str
    parent: str

    def resolve(self, worker, package, limits):
        u, frame, original = _check(worker, package)
        require(
            self.version == worker.version and self.admission == worker.case.key,
            "changed build or admission",
        )
        parent = worker.read(worker.units[package.parent])
        require(
            parent.seal == self.parent and parent.mapping["prefix"] == frame.prefix,
            "changed parent",
        )
        j = worker.journal
        context = (
            self.version,
            self.admission,
            self.parent,
            package.predecessor,
            j.namespace,
            j.seed(worker.case),
            digest(worker.case.decision["runtime"]),
        )
        reservation = digest([context, asdict(package), asdict(limits)])
        return u, frame, original, parent, context, reservation

    def scope(self, reservation, piece):
        return {
            "package": reservation,
            "task": piece.key,
            "generation": piece.generation,
            "parent": self.parent,
            "member": self.admission,
        }


def verify(worker, package, limits, binding, *, receipt=None):
    """Read one immutable return. Report each original obligation separately.

    Scope comes from the receiver's expected package, never a worker summary.
    The writer must still match authority and fence the current generation.
    No absence or incomplete child is promoted to a successful original task.
    """
    limits.stop()
    u, frame, _, parent, _, reservation = binding.resolve(worker, package, limits)
    if receipt is not None:
        require(receipt["reservation"] == reservation, "foreign package receipt")
    j = worker.journal
    history = attempts(j, u)
    child = worker.isolated_reader(
        u,
        [parent],
        prepared=(_Layouts(frame), acquire.describe(frame, worker.case)),
        snapshot=(
            reservation,
            package.predecessor,
            tuple(g for part in package.batches for g, _ in part.positions),
        ),
    )
    verified, missing, rejected = {}, [], {}
    for part in package.batches:
        scope = binding.scope(reservation, part)
        for group, _ in part.positions:
            key = part.key, part.generation, group
            rows = history[group]
            try:
                present = j.path(u, group).exists()
                check = claims(rows, {group} if present else set())
                if not present:
                    missing.append(key)
                    continue
                series = child(group)
                token = series.attempts[group]
                check(group, token)
                require(
                    rows[token].get("scope") == scope, "foreign package or generation"
                )
                verified[key] = series.pins[group]
            except (ValueError, KeyError, TypeError) as exc:
                rejected[key] = str(exc)
    return verified, missing, rejected


def execute(worker, package, limits, binding):
    """Development successor engine. Production needs a separate signed transition.

    The native child writer serializes conflicting owners. A failed child remains
    failed in its own history. After any exception the entire resident cache is
    discarded. Remaining siblings may be sent to a clean owner. A duplicate
    delivery never republishes an existing result.
    """
    from ..operators.live import session

    stop = limits.stop()
    require(time_ns() < stop, "expired lease")
    j = worker.journal
    require(j.namespace == "development", "unregistered production engine")
    with (
        shared(j.base.parents[1]),
        writes_before(stop),
        session(
            worker.case.op.op,
            worker.metrics,
            warm=worker.warm_words,
            fork=worker.fast_fork,
        ),
    ):
        discard(worker.case)
        u, frame, original, parent, context, reservation = binding.resolve(
            worker, package, limits
        )
        prepared = _Layouts(frame), acquire.describe(frame, worker.case)
        canonical = Prefixes(worker.case, frame, (context, reservation), worker.metrics)
        resident = _Batch(package.predecessor, original, canonical)
        worker.metrics["batches"] += 1
        completed = []
        charged = requests = 0
        reason = None
        try:
            for piece in package.pieces():
                for group, n in piece.positions:
                    if time_ns() + limits.child_ns >= stop:
                        reason = "deadline"
                    elif requests + n > limits.queries:
                        reason = "requests"
                    elif (
                        getrusage(RUSAGE_SELF).ru_maxrss * 1024 + limits.child_memory
                        > limits.memory
                    ):
                        reason = "memory"
                    elif charged + limits.packet + 16384 > limits.retained:
                        reason = "storage"
                    if reason:
                        break
                    scope = binding.scope(reservation, piece)
                    with j.writer(
                        u, group, scope=scope, packet=limits.packet
                    ) as attempt:
                        result = worker._walk(
                            u,
                            [parent],
                            attempt=attempt,
                            only=group,
                            prepared=prepared,
                            batch=resident,
                        )
                    stat = j.path(u, group).stat()
                    # One rounded group plus room for lock, directory and signed ledger.
                    charged += stat.st_blocks * 512 + 16384
                    require(charged <= limits.retained, "physical allocation exceeded")
                    requests += n
                    completed.append(
                        (piece.key, piece.generation, group, result.pins[group])
                    )
                if reason:
                    break
        finally:
            canonical.close()
            if resident.owner is not None:
                require(
                    resident.witness == digest(resident.owner.identity()),
                    "parent changed",
                )
        return {
            "reservation": reservation,
            "committed": completed,
            "queries": requests,
            "charged": charged,
            "reason": reason,
            "peak_kib": getrusage(RUSAGE_SELF).ru_maxrss,
        }
