"""Small, model-free reference for the two clocks of Part A.

The v1.3 assignment and request laws are due to Michail Athanasios Peppas.
Assignment uses physical rows before request selection. Observation is a
bounded teaching reference, with an immutable ordered log as the entire state.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from fractions import Fraction
from hashlib import sha256
from itertools import chain, pairwise
from json import dumps

Identity = int | str
History = tuple[Identity, ...]


def tick(value: int) -> int:
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError("An exact signed 64-bit tick is required")
    return value


def horizon(contact_scale: int | None) -> int:
    """Only historical HighSchool2013 uses a positive tick scale here."""
    if contact_scale is None:
        return 0
    if tick(contact_scale) <= 0:
        raise ValueError("Expected positive ticks per second")
    return tick(20 * contact_scale)


def physical_id(value: Identity) -> None:
    if type(value) is int and tick(value) > 0:
        return
    if type(value) is str and value:  # Named events for worked examples.
        return
    raise ValueError("Invalid physical identity")


@dataclass(frozen=True, slots=True)
class Event:
    event_id: Identity
    source: str
    destination: str
    tick: int
    available: int
    tie_only: bool = False

    def __post_init__(self):
        physical_id(self.event_id)
        if any(type(x) is not str or not x for x in (self.source, self.destination)):
            raise ValueError("Expected original source and destination strings")
        if tick(self.available) < tick(self.tick):
            raise ValueError("Interaction cannot arrive before completion")
        if type(self.tie_only) is not bool or (
            self.tie_only and self.available != self.tick
        ):
            raise ValueError("The tie-only control has zero delay")


def _draw(seed: int, key: list) -> float:
    encoded = dumps([seed, key], separators=(",", ":")).encode("utf-8")
    return int.from_bytes(sha256(encoded).digest()[:8], "big") / 2**64


def assign(
    rows: Iterable[tuple[int, str, str, int]],
    family: str,
    *,
    seed: int | None = None,
    p: Fraction = Fraction(0),
    d: int = 0,
    L: int = 1,
    t0: int = 0,
) -> tuple[Event, ...]:
    """Mark a complete point suffix, returning events in chronological order.

    Accept original identifiers only. No model, intensity label, request
    calendar or destination enters the draw. Convert the registered rational
    once, since v1.3 compares two binary64 values.
    """
    tick(t0)
    if tick(L) <= 0 or tick(d) < 0 or type(p) is not Fraction or not 0 <= p <= 1:
        raise ValueError("Invalid window, delay or exact probability")
    if seed is not None and type(seed) is not int:
        raise ValueError("Expected an integer arrival seed")
    if family in ("no_delay", "tie_only"):
        if p or d or seed != (7611 if family == "tie_only" else None):
            raise ValueError("No-delay and tie-only controls have distinct fixed keys")
    elif (
        family not in ("independent", "node-correlated")
        or seed is None
        or not p
        or not d
    ):
        raise ValueError(
            "Expected a point delay family, seed, positive probability and depth"
        )

    probability = float(p)
    assigned = []
    seen = set()
    for eid, src, dst, t in rows:
        if type(eid) is not int or eid in seen or type(src) is not str:
            raise ValueError(
                "Expected unique physical row IDs and original source strings"
            )
        seen.add(eid)
        window = tick((tick(t) - t0) // L)
        if family == "independent":
            marked = _draw(seed, ["event", eid]) < probability
        elif family == "node-correlated":
            marked = _draw(seed, ["actor", src, window]) < probability
        else:
            marked = False
        assigned.append(
            Event(eid, src, dst, t, t + (d if marked else 0), family == "tie_only")
        )
    if not assigned:
        raise ValueError("Empty physical suffix")
    return tuple(sorted(assigned, key=lambda e: (e.tick, e.event_id)))


def _arrival(e: Event):
    secondary = _draw(7611, ["tie", e.event_id]) if e.tie_only else e.event_id
    return e.available, secondary, e.event_id


@dataclass(frozen=True, slots=True)
class Decision:
    tick: int
    targets: History
    hindsight: History
    available: History
    before: History  # P immediately before ingestion
    queue: History  # admissible A minus prior P, in processing order
    actual: History
    canonical: History
    pending: History  # arrived but time-ineligible, retained after scoring
    outside: History  # all unarrived IDs, including future groups
    scores: tuple[str, ...]


def decision_reference(
    events: Iterable[Event], r: int, *, contact_scale: int | None = None
) -> tuple[History, History, History]:
    """Cold scan of H, A and physical targets, independent of the live cursor."""
    end = tick(tick(r) + horizon(contact_scale))
    ordered = sorted(events, key=lambda e: (e.tick, e.event_id))
    history = [
        e for e in ordered if e.tick < r or (contact_scale is not None and e.tick == r)
    ]
    return (
        tuple(e.event_id for e in history),
        tuple(e.event_id for e in history if e.available <= r),
        tuple(e.event_id for e in ordered if e.tick == end),
    )


def replay(ids: History) -> str:
    """Read the illustrative log. Exact comparisons always use the ID tuples."""
    return "".join(map(str, ids))


def observe(
    events: Iterable[Event],
    requests: Iterable[int],
    *,
    contact_scale: int | None = None,
) -> tuple[Decision, ...]:
    """Ingest once per physical event, then read the same state for a whole group.

    With contact_scale set, each physical target gets two reads and completions
    exactly at the decision are included. Stop after the last group of reads.
    """
    events = tuple(events)
    by_id = {e.event_id: e for e in events}
    if len(events) != len(by_id) or len({type(i) for i in by_id}) != 1:
        raise ValueError(
            "Expected a nonempty stream of distinct, consistently typed IDs"
        )
    if len({e.tie_only for e in events}) != 1:
        raise ValueError("Mixed control and delay streams")
    if contact_scale is not None and any(
        e.source == e.destination or e.tie_only or e.available != e.tick for e in events
    ):
        raise ValueError(
            "Historical contacts require distinct endpoints and chronological replay"
        )
    schedule = tuple(tick(r) for r in requests)
    if not schedule or any(b <= a for a, b in pairwise(schedule)):
        raise ValueError("Expected distinct requests in increasing tick order")

    arrivals = sorted(events, key=_arrival)
    cursor = 0
    pending = []
    applied = []
    decisions = []
    for r in schedule:
        before = tuple(applied)
        start = cursor
        while cursor < len(arrivals) and arrivals[cursor].available <= r:
            cursor += 1
        deferred = []
        for e in chain(pending, arrivals[start:cursor]):
            if e.tick > r or (e.tick == r and contact_scale is None):
                deferred.append(e)
            else:
                applied.append(e.event_id)
        pending = deferred
        actual = tuple(applied)
        history, available, targets = decision_reference(
            events, r, contact_scale=contact_scale
        )
        if not targets:
            raise ValueError("Request without a physical target group")
        if not set(before) <= set(available) <= set(history):
            raise ValueError("Pre-ingestion history outside cutoff")
        # C(P) orders the processing log. C(A) comes from an independent scan
        # of the physical stream. Ordered equality also catches duplicate updates.
        canonical = tuple(sorted(actual, key=lambda i: (by_id[i].tick, i)))
        if canonical != available or replay(canonical) != replay(available):
            raise ValueError("Canonical histories disagree after ingestion")
        reads = 2 if contact_scale is not None else 1
        scores = tuple(replay(actual) for _ in range(reads * len(targets)))
        decisions.append(
            Decision(
                r,
                targets,
                history,
                available,
                before,
                actual[len(before) :],
                actual,
                canonical,
                tuple(e.event_id for e in pending),
                tuple(e.event_id for e in arrivals[cursor:]),
                scores,
            )
        )
    return tuple(decisions)


# Constructed example. Letters distinguish physical occurrences.
EXAMPLE = (
    Event("A", "u", "a", 10, 20),
    Event("B", "u", "b", 12, 12),
    Event("C", "u", "c", 15, 15),
    Event("F", "u", "f", 17, 24),
    Event("D", "u", "d", 20, 20),
    Event("E", "u", "e", 20, 20),
)
