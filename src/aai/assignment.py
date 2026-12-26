"""Physical point suffixes, actual arrival cursors and independent cold histories."""

from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from fractions import Fraction
from itertools import chain, groupby
from math import ceil

from .design import require
from .evaluation import Point, queries
from .lineage import digest
from .plan import positions
from .temporal import _arrival, assign


def parameters(study, unit):
    s = study.spec["streams"][unit.dataset]
    family, _, level = unit.regime.partition("/")
    p = Fraction(*s[level]["p"]) if level else Fraction()
    d = s[level]["d"] if level else 0
    width = s["L"]
    v = unit.variant
    if v and v != "within_window_shuffle":
        ratio = Fraction(1, 2) if v.endswith("/2") else Fraction(2)
        if v[0] == "p":
            p *= ratio
        elif v[0] == "d":
            d = max(1, int(d * ratio))
        else:
            width = max(1, int(width * ratio))
    return {
        "family": family,
        "seed": unit.arrival_seed,
        "p": p,
        "d": d,
        "L": width,
        "t0": s["t0"],
    }


def mark(events, params, shuffle):
    rows = ((e.eid, e.source, e.destination, e.tick) for e in events)
    marked = assign(rows, **params)
    if not shuffle:
        return marked
    changed = {}

    def window(e):
        return (e.tick - params["t0"]) // params["L"]

    for w, part in groupby(marked, key=window):
        donor = sorted(part, key=lambda e: e.event_id)
        recipients = sorted(
            donor, key=lambda e: (digest([params["seed"], w, e.event_id]), e.event_id)
        )
        for a, b in zip(donor, recipients, strict=True):
            changed[b.event_id] = b.tick + a.available - a.tick
    return tuple(replace(e, available=changed[e.event_id]) for e in marked)


@dataclass(frozen=True)
class Cursor:
    processed: tuple = ()
    pending: tuple = ()
    arrived: int = 0


class Frame:
    def __init__(self, study, unit, case):
        self.unit = unit
        self.catalog = case.catalog
        self.dev = case.namespace == "development"
        if unit.family == "intervention":
            # The registered TGN swaps require two disjoint roles, including S0.
            targets = set(case.catalog)
            require(
                unit.model == "M1"
                and unit.dataset in ("mooc", "wikipedia")
                and all(
                    e.src not in targets and e.dst in targets
                    for e in chain(case.warmup, case.events)
                ),
                "non-bipartite intervention history",
            )
        self.positions = positions(study, unit, self.dev)
        self.chronological_positions = (
            positions(study, replace(unit, family="controls"), self.dev)
            if unit.regime == "no_delay" and unit.family in ("controls", "dense")
            else ()
        )
        self.stream = s = study.spec["streams"][unit.dataset]
        self.params = parameters(study, unit)
        # Truncate only at a complete physical horizon, never at the sampled requests.
        n = len(case.events)
        if unit.schedule == "original":
            if self.dev:
                end = sorted({x.tick for x in case.events})[20]
                n = sum(e.tick <= end for e in case.events)
            else:
                n = s["through_event"]
        events = case.events[:n]
        require(
            n == len(case.events) or events[-1].tick < case.events[n].tick,
            "split group",
        )
        marks = mark(events, self.params, unit.variant == "within_window_shuffle")
        self.arrivals = tuple(e.event_id for e in sorted(marks, key=_arrival))
        self.ordered = tuple(
            replace(e, available=m.available)
            for e, m in zip(events, marks, strict=True)
            if (e.eid, e.tick) == (m.event_id, m.tick)
        )
        require(len(self.ordered) == n, "physical order")
        self.by_id = {e.eid: e for e in self.ordered}
        self.groups = tuple(
            tuple(g) for _, g in groupby(self.ordered, key=lambda e: e.tick)
        )
        if not self.dev:
            required = [r for r in study.primary if r["dataset"] == unit.dataset]
            if unit.schedule != "original":
                required += study.extension
            require(
                all(
                    len(self.groups[r["group_index"]]) == r["queries"] for r in required
                )
                and all(
                    sum(map(len, self.groups[: r["group_index"] + 1]))
                    == r["through_event"]
                    for r in required
                    if "through_event" in r
                ),
                "calendar support",
            )
            if unit.schedule != "original":
                require(
                    len(self.groups) == s["test_groups"] and n == s["test"],
                    "frame size",
                )
        self.original_end = (
            20
            if self.dev
            else next(
                r["group_index"]
                for r in reversed(study.primary)
                if r["dataset"] == unit.dataset
            )
        )
        self.prefix = self.mapping(self.original_end)
        self.midpoint = (len(self.groups) - 2) // 2
        if not self.dev and unit.schedule == "original":
            require(self.midpoint == s["midpoint_group"], "original midpoint")

    def mapping(self, end):
        return digest(
            [(e.eid, e.tick, e.available) for g in self.groups[: end + 1] for e in g]
        )

    def tick(self, i):
        return self.groups[i][0].tick

    def queries(self, i):
        return queries(
            [Point(e.eid, e.src, e.dst, e.tick) for e in self.groups[i]], self.catalog
        )

    def advance(self, cursor, r):
        end = cursor.arrived
        while (
            end < len(self.arrivals) and self.by_id[self.arrivals[end]].available <= r
        ):
            end += 1
        pending, queue = [], []
        for eid in cursor.pending + self.arrivals[cursor.arrived : end]:
            (queue if self.by_id[eid].tick < r else pending).append(eid)
        return Cursor(cursor.processed + tuple(queue), tuple(pending), end), queue

    def history(self, r, cursor, *, inclusive=False):
        h = [e for e in self.ordered if e.tick < r or (inclusive and e.tick == r)]
        a = [e for e in h if e.available <= r]
        p = [self.by_id[k] for k in cursor.processed]
        return {
            "P": p,
            "A": a,
            "H": [e if e.available <= r else replace(e, available=e.tick) for e in h],
        }


def words(events):
    return [[e.eid, e.tick, e.available] for e in events]


def disorder(events, order, params, warm, cutoff):
    """Kendall inversions and shared-endpoint subsets in O(n log n) time."""
    pos = {e.eid: i for i, e in enumerate(events)}
    require(
        len(pos) == len(order) == len(events) and set(order) == pos.keys(),
        "disorder support",
    )
    tree = defaultdict(int)

    def greater(key, i):
        k, total = i + 1, 0
        while k:
            total += tree[key, k]
            k -= k & -k
        k = i + 1
        while k <= len(events):
            tree[key, k] += 1
            k += k & -k
        tree[key, 0] += 1
        return tree[key, 0] - 1 - total

    inv = ties = shared = late = absolute = maximum = 0
    latest = None
    for j, k in enumerate(order):
        i = pos[k]
        e = events[i]
        inv += greater("all", i)
        ties += greater(("time", e.tick), i)
        ends = tuple(sorted({e.src, e.dst}))
        shared += sum(greater(v, i) for v in ends)
        if len(ends) == 2:
            shared -= greater(ends, i)
        absolute += abs(i - j)
        maximum = max(maximum, abs(i - j))
        late += int(latest is not None and latest > e.tick)
        latest = e.tick if latest is None else max(e.tick, latest)
    n = len(events)
    delays = sorted(e.available - e.tick for e in events)
    marked = [e for e in events if e.tick < e.available]
    counts = Counter(e.source for e in marked)
    cluster = Counter(
        (e.source, (e.tick - params["t0"]) // params["L"]) for e in marked
    )

    def q(p):
        return delays[ceil(p * n) - 1] if n else None

    return {
        "n": n,
        "marked": len(marked),
        "fraction": len(marked) / n if n else None,
        "median_ticks": q(0.5),
        "p95_ticks": q(0.95),
        "max_ticks": q(1),
        "late": late,
        "beyond": sum(e.available > cutoff for e in events),
        "inversions": inv,
        "pairs": n * (n - 1) // 2,
        "tie_inversions": ties,
        "shared": shared,
        "absolute": absolute,
        "max_displacement": maximum if n else None,
        "max_tie_group": max(Counter(e.tick for e in events).values(), default=None),
        "peak_marked_count": max(counts.values(), default=0),
        "max_marked_source_share": max(counts.values()) / len(marked)
        if marked
        else None,
        "mean_displacement": absolute / n if n else None,
        "actors": len(counts),
        "concentration": sum((c / len(marked)) ** 2 for c in counts.values())
        if marked
        else None,
        "clustered": sum(c for c in cluster.values() if c > 1),
        "warm_source_total": sum(warm.source[e.src] for e in marked),
    }
