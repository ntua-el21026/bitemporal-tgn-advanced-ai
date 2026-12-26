"""Registered course workload and recovery obligations, independent of host and attempt.

The physical calendar follows M. A. Peppas, Part A v1.3 §10.3. Only the two
AAI-A-1.0 routes and spacings enter this register. Planning never opens events.
"""

from collections import Counter
from dataclasses import asdict, dataclass, replace
from fractions import Fraction
from itertools import groupby, pairwise
from typing import Any

from ..design import read_design, require
from ..evaluation import Catalog, Point, Query, queries
from ..lineage import digest
from ..readback import Event
from ..temporal import assign

_ORDERS = ("ABDC", "BCAD", "CDBA", "DACB")


@dataclass(frozen=True)
class Slot:
    schedule: str
    dataset: str
    model: str
    role: str
    policy: str | None = None
    configuration: str | None = None
    repetition: int | None = None
    position: int | None = None

    @property
    def key(self):
        parts = (self.schedule, self.role, self.repetition, self.policy)
        return "/".join(str(p) for p in parts if p is not None)

    @property
    def block(self):
        return f"{self.schedule}/{self.repetition}" if self.role == "minimal" else None

    @property
    def audit(self):
        return self.key + "/audit" if self.role in ("minimal", "profile") else None


def _registered(study):
    design = study.spec["recovery"]
    config = design["policies"]
    require(
        config
        == {
            "A": "full/base",
            "B": "checkpoint/1024_2_2",
            "C": "query/base",
            "D": "buffer/32_1",
        },
        "policy configurations",
    )
    for j, row in enumerate(study.recovery):
        schedule = row["schedule"]
        route = schedule, row["dataset"], row["model"]
        require(
            row["horizon_events"]
            == design["horizon_first_complete_at_or_above"]
            == 2048,
            "physical recovery frame",
        )

        def fifth(p, schedule=schedule):
            return digest(
                [study.spec["id"], schedule, 5, "minimal", config[p]]
            ), config[p]

        orders = [_ORDERS[(j + i) % 4] for i in range(4)] + [
            "".join(sorted(config, key=fifth))
        ]
        for rep, order in enumerate(orders, 1):
            require(row[f"order_{rep}"] == order, "unregistered execution order")
            for pos, p in enumerate(order, 1):
                yield Slot(*route, "minimal", p, config[p], rep, pos)
        for p in "ABCD":
            yield Slot(*route, "profile", p, config[p])
        for role in ("native", "diagnostic"):
            yield Slot(*route, role)


def plan(study=None):
    """Stable process identities. A replacement has a new attempt and verification."""
    study = study or read_design()
    slots = {s.key: s for s in _registered(study)}
    require(
        len(slots) == study.spec["recovery"]["process_slots"] == 208
        and len({s.audit for s in slots.values() if s.audit}) == 192,
        "recovery process register",
    )
    return slots


def blocks(study=None):
    matched = {}
    for s in plan(study).values():
        if s.block:
            matched.setdefault(s.block, []).append(s)
    require(
        len(matched) == 40 and all(len(v) == 4 for v in matched.values()),
        "matched blocks",
    )
    return {k: tuple(v) for k, v in matched.items()}


def inventory(study=None):
    """Count overlapping schedules once each before policy expansion."""
    study = study or read_design()
    slots = plan(study)
    counts = Counter(s.role for s in slots.values())
    totals = {
        k: sum(r[k] for r in study.recovery) for k in ("groups", "queries", "positions")
    }
    require(
        totals == {"groups": 6220, "queries": 6431, "positions": 643047}, "offered work"
    )
    table = {
        "schedules": len(study.recovery),
        "clean_timings": counts["minimal"],
        "profiles": counts["profile"],
        "untimed": counts["diagnostic"] + counts["native"],
        "private_audits": sum(s.audit is not None for s in slots.values()),
        "process_slots": len(slots),
    }
    require(
        all(study.spec["recovery"][k] == v for k, v in table.items()), "planned support"
    )
    combined = study.spec["diagnosis"]["planning_rows"] + len(slots)
    require(combined == study.spec["planning_units"] == 1550, "course obligation count")
    return (
        totals
        | table
        | {
            "blocks": len({s.block for s in slots.values() if s.block}),
            "planning_units": combined,
        }
    )


def exercise(study=None):
    """Frozen primary identities for restoration from the separate physical copy."""
    from ..plan import plan as diagnostic_plan

    study = study or read_design()
    (diagnosis,) = (
        k
        for k, u in diagnostic_plan(study).items()
        if u.family == "original"
        and u.member == "mooc/M1/27611"
        and u.arrival_seed == 7611
        and u.regime == "node-correlated/higher"
    )
    return (diagnosis, *(s.key for s in blocks(study)["R08/1"]))


@dataclass(frozen=True)
class Group:
    index: int
    tick: int
    queries: tuple[Query, ...]
    bucket: int


@dataclass(frozen=True)
class Workload:
    case: Any
    schedule: str
    events: tuple[Event, ...]
    groups: tuple[Group, ...]
    key: str
    gaps: tuple[int, ...]
    ticks_per_second: int
    midpoint: int
    delay_ticks: int
    frame: tuple[int, ...]
    assignment: str
    empty_buckets: tuple[int, ...]
    common: tuple[int, ...]

    @property
    def horizon(self):
        return len(self.events)


def _events(case, row, stream, settings):
    development = case.namespace == "development"
    end = len(case.events) if development else row["horizon_events"]
    require(0 < end <= len(case.events), "missing physical event horizon")
    # The issued cuts end exactly at the target. Reject a truncated crossing group.
    require(
        end == len(case.events) or case.events[end - 1].tick < case.events[end].tick,
        "split terminal group",
    )
    physical = case.events[:end]
    require(
        case.warmup[0].tick == stream["t0"]
        and case.warmup[-1].tick < physical[0].tick
        and all(e.tick == e.available for e in physical)
        and all((a.tick, a.eid) < (b.tick, b.eid) for a, b in pairwise(physical)),
        "physical order, clock or preassigned suffix",
    )
    intensity = stream[row["intensity"]]
    marked = assign(
        ((e.eid, e.source, e.destination, e.tick) for e in physical),
        settings["family"],
        seed=settings["arrival_seed"],
        p=Fraction(*intensity["p"]),
        d=intensity["d"],
        L=stream["L"],
        t0=stream["t0"],
    )
    return tuple(
        replace(e, available=m.available) for e, m in zip(physical, marked, strict=True)
    )


def _calendar(ticks, quarter_units, delay):
    latest = {}
    for i, t in enumerate(ticks):
        bucket = 4 * (ticks[-1] - t) // (quarter_units * delay)
        latest[bucket] = i
    return {index: bucket for bucket, index in latest.items()}


def build(case, schedule_id, study=None):
    """Bind the physical operands at every common cut, separately from admission."""
    study = study or read_design()
    rows = {r["schedule"]: r for r in study.recovery}
    require(schedule_id in rows, "unregistered workload")
    row = rows[schedule_id]
    settings = study.spec["recovery"]
    require(
        case.role == "recovery"
        and case.namespace in ("development", "production")
        and (case.dataset, case.model, case.seed)
        == (row["dataset"], row["model"], settings["training_seed"]),
        "wrong recovery decision",
    )
    stream = study.spec["streams"][case.dataset]
    events = _events(case, row, stream, settings)
    physical = tuple(tuple(g) for _, g in groupby(events, key=lambda e: e.tick))
    ticks = tuple(g[0].tick for g in physical)
    delay = row["delay_ticks"]
    require(
        len(ticks) >= 2 and delay == stream[row["intensity"]]["d"], "physical frame"
    )
    wide, narrow = (_calendar(ticks, b, delay) for b in (16, 4))
    terminal = len(ticks) - 1
    require(
        wide.keys() <= narrow.keys() and wide[terminal] == narrow[terminal] == 0,
        "nonnested calendars",
    )
    selected = {4: narrow, 16: wide}[row["quarter_units"]]
    catalog = Catalog(case.catalog)
    groups = []
    for i, bucket in selected.items():
        points = (Point(e.eid, e.src, e.dst, e.tick) for e in physical[i])
        groups.append(Group(i, ticks[i], queries(points, catalog), bucket))
    assignment = digest(
        [
            case.key,
            case.namespace,
            settings["arrival_seed"],
            row["intensity"],
            catalog.identity,
            [asdict(e) for e in events],
        ]
    )
    if case.namespace == "production":
        require(
            len(groups) == row["groups"]
            and sum(len(g.queries) for g in groups) == row["queries"]
            and sum(len(q.input.candidates) for g in groups for q in g.queries)
            == row["positions"],
            "registered decision and candidate counts",
        )
    key = digest([assignment, row, [asdict(g) for g in groups]])
    empty = tuple(
        sorted(set(range(max(selected.values()) + 1)) - set(selected.values()))
    )
    # The terminal targets themselves are not time-eligible at the final score.
    return Workload(
        case,
        schedule_id,
        events,
        tuple(groups),
        key,
        tuple(b.tick - a.tick for a, b in pairwise(groups)),
        stream["ticks_per_second"],
        ticks[(len(ticks) - 2) // 2],
        delay,
        ticks,
        assignment,
        empty,
        tuple(wide),
    )


def check_common(a, b):
    """Compare the two spacings before any matched measurement of this intensity."""
    wide, narrow = sorted((a, b), key=lambda w: len(w.groups))
    index = {g.index: g for g in narrow.groups}
    require(
        a.schedule != b.schedule
        and a.assignment == b.assignment
        and a.events == b.events
        and a.frame == b.frame
        and a.groups[-1].tick == b.groups[-1].tick
        and a.common == b.common == tuple(g.index for g in wide.groups)
        and all(
            g.index in index
            and (g.tick, g.queries) == (index[g.index].tick, index[g.index].queries)
            for g in wide.groups
        ),
        "different physical mapping, common cut or target layout",
    )


def metadata(w):
    """Schedule-level support and observed severity without raw events or queries."""
    return {
        "schedule": w.schedule,
        "events": w.horizon,
        "groups": len(w.groups),
        "queries": sum(len(g.queries) for g in w.groups),
        "positions": sum(len(q.input.candidates) for g in w.groups for q in g.queries),
        "empty_buckets": list(w.empty_buckets),
        "common_cuts": len(w.common),
        "gaps": list(w.gaps),
        "ticks_per_second": w.ticks_per_second,
        "marked": sum(e.tick < e.available for e in w.events),
        "delayed_past_terminal": sum(e.available > w.frame[-1] for e in w.events),
        "delay_ticks": w.delay_ticks,
    }
