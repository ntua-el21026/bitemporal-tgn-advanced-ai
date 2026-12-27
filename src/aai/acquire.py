"""One untimed point trajectory with live and cold audits (Peppas, Part A v1.3).

All state here is private. The original owner never sees an extra request.
"""

from bisect import bisect_left, bisect_right
from collections import Counter
from dataclasses import asdict, dataclass, replace

from .assignment import Cursor, disorder, words
from .design import require
from .lineage import digest
from .outcomes import Warmup, checked, context, reduce_probe
from .temporal import _draw


def _score(op, layout, pin):
    scores, access = [], []
    for q in layout:
        values, trace = op.score(q.input)
        scores.append(list(values))
        access.append(trace)
        require(not trace["writes"] and op.identity() == pin, "mutating score")
    return scores, access


def _update(op, events, reads, writes, twin=None):
    for j, e in enumerate(events):
        step = op.step(e)
        if twin is not None:
            require(twin.step(e) == step, "different continuation access")
            if j == 0:
                require(twin.identity() == op.identity(), "next transition")
        reads.update(str(i) for i in step["reads"])
        writes.update(str(i) for i in step["writes"])


def cold(case, events):
    op = case.op.fork()
    reads, writes = Counter(), Counter()
    _update(op, events, reads, writes)
    return op, reads, writes


def observe(events, layout, op, reads, writes, *, twin=None):
    state = op.live()
    pin = op.identity()
    scores, access = _score(op, layout, pin)
    if twin is not None:
        # The detached scorer has just been checked against the live twin.
        # Keep the independent prediction and both post-score owner checks.
        scorer, twin_pin = twin.fork_with_identity()
        require(
            twin_pin == op.identity() == pin
            and digest(_score(scorer, layout, twin_pin)) == digest((scores, access))
            and twin.identity() == op.identity() == pin,
            "detached prediction or live state",
        )
    elif not scores or type(layout) is not tuple:
        # A nonempty fixed tuple ends at the final per-query owner check.
        # Other iterators may still execute code while reporting exhaustion.
        require(op.identity() == pin, "changed observation")
    current = Counter(str(i) for row in access for i in row["reads"])
    return {
        "history": words(events),
        "state": state,
        "scores": scores,
        "access": access,
        "reads": sorted(map(int, reads)),
        "updated": sorted(map(int, writes)),
        "current": sorted(map(int, current)),
        "read_counts": dict(reads + current),
        "write_counts": dict(writes),
        "pin": pin,
    }


@dataclass
class Boundary:
    live: object
    twin: object
    cursor: Cursor
    reads: Counter
    writes: Counter
    reference: set

    def fork(self):
        return Boundary(
            self.live.fork(),
            self.twin.fork(),
            self.cursor,
            self.reads.copy(),
            self.writes.copy(),
            self.reference.copy(),
        )

    def identity(self):
        pin = self.live.identity()
        require(pin == self.twin.identity(), "live twin")
        return {
            "pin": pin,
            "cursor": asdict(self.cursor),
            "reads": dict(self.reads),
            "writes": dict(self.writes),
            "reference": sorted(self.reference),
        }


def restore(case, record, blob, *, live=None):
    if record is None:
        return Boundary(
            case.op.fork(), case.op.fork(), Cursor(), Counter(), Counter(), set()
        )
    item = record["boundary"]
    cur = item["cursor"]
    cursor = Cursor(tuple(cur["processed"]), tuple(cur["pending"]), cur["arrived"])
    if live is None:
        live = case.op.resume(blob)
    b = Boundary(
        live,
        live.fork(),
        cursor,
        Counter(item["reads"]),
        Counter(item["writes"]),
        set(item["reference"]),
    )
    require(digest(b.identity()) == digest(item), "restored boundary")
    return b


def _cold_histories(frame, group, inclusive):
    """Derive incorporation order from physical rows and the request calendar.

    An event first enters at the later of two positions. One is the first
    request at or after availability. The other is the first request strictly
    after the event. Within a position every deferred arrival predates every
    new arrival. The arrival key therefore retains pending order. At a private
    post-observation cutoff the remaining visible events follow those admitted
    by all real decisions through that tick, including a coincident decision.
    """
    r = frame.tick(group)
    ticks = tuple(frame.tick(i) for i in frame.positions if i <= group)
    tie = frame.params["family"] == "tie_only"

    def incorporation(e):
        position = max(bisect_left(ticks, e.available), bisect_right(ticks, e.tick))
        secondary = _draw(7611, ["tie", e.eid]) if tie else e.eid
        return position, e.available, secondary, e.eid

    physical = sorted(
        (e for e in frame.ordered if e.tick < r or inclusive and e.tick == r),
        key=lambda e: (e.tick, e.eid),
    )
    available = [e for e in physical if e.available <= r]
    return {
        "P": sorted(available, key=incorporation),
        "A": available,
        "H": [
            e if e.available <= r else replace(e, available=e.tick) for e in physical
        ],
    }


def _anchor(case, frame, group, live=None):
    """Private post-observation midpoint or authentic post-score terminal."""
    r = frame.tick(group)
    inclusive = live is None
    h = _cold_histories(frame, group, inclusive)
    actual = cold(case, h["P"])[0].identity()
    if live is not None:
        require(actual == live.identity(), "cold terminal continuation")
    else:
        audit, cursor = case.op.fork(), Cursor()
        for i in frame.positions:
            if i > group:
                break
            cursor, queue = frame.advance(cursor, frame.tick(i))
            for eid in queue:
                audit.step(frame.by_id[eid])
        for eid in cursor.pending + frame.arrivals[cursor.arrived :]:
            e = frame.by_id[eid]
            if e.available > r:
                break
            audit.step(e)
        require(audit.identity() == actual, "independent midpoint continuation")
    pins = {}
    for key in ("A", "H"):
        events = h[key]
        pins[key] = {
            "history": digest(words(events)),
            "state": cold(case, events)[0].identity(),
        }
        if inclusive:
            audit = case.op.fork()
            for g in frame.groups[: group + 1]:
                for e in g:
                    if e.available <= r:
                        audit.step(e)
                    elif key == "H":
                        audit.step(replace(e, available=e.tick))
            require(
                audit.identity() == pins[key]["state"], "independent canonical midpoint"
            )
    return {
        "group": group,
        "phase": "post_observe" if inclusive else "post_score",
        "actual": actual,
        "processed": digest(words(h["P"])),
        **pins,
    }


def inputs(frame, group, state, phase, case, warm, prior):
    u = frame.unit
    r = frame.tick(group)
    h = frame.history(r, state)
    layout = frame.queries(group)
    heuristics, strata = context(warm, frame.ordered, [e.eid for e in h["A"]], layout)
    probe = {
        "dataset": u.dataset,
        "model": u.model,
        "training_seed": u.training_seed,
        "arrival_seed": u.arrival_seed,
        "regime": u.regime,
        "schedule": u.schedule,
        "group": group,
        "tick": r,
        "phase": phase,
        "nodes": case.nodes,
        "history": {k: words(v) for k, v in h.items()},
        "queries": [asdict(q) for q in layout],
        "catalog": case.catalog,
        "heuristics": heuristics,
        "strata": strata,
        "prior_reads": sorted(prior),
        "warm_nodes": sorted(warm.source.keys() | warm.destination.keys()),
    }
    return probe, h, layout


class Canonical:
    """Continuous controls use separate owners by phase and comparison."""

    def __init__(self, case):
        self.case = case
        self.arms = {}

    def prepare(self, name, events, *, phase=None, tick=None):
        name = phase, name
        key = tuple((e.eid, e.tick, e.available) for e in events)
        # Within this immutable frame only availability can vary for a given ID.
        if name in self.arms:
            prefix, owner, reads, writes, pin = self.arms[name]
            require(owner.identity() == pin, "changed canonical owner")
            if key[: len(prefix)] == prefix:
                _update(owner, events[len(prefix) :], reads, writes)
            else:
                owner, reads, writes = cold(self.case, events)
        else:
            owner, reads, writes = cold(self.case, events)
        self.arms[name] = (key, owner, reads, writes, owner.identity())
        return owner, reads, writes


def _canonical(case, canonical, name, phase, tick, events):
    if canonical is None:
        return cold(case, events)
    return canonical.prepare(name, events, phase=phase, tick=tick)


def successor(case, frame, group, b, canonical=None, *, phase="post"):
    """Advance exactly one real decision, including all cumulative observations."""
    r = frame.tick(group)
    b.cursor, queue = frame.advance(b.cursor, r)
    _update(b.live, [frame.by_id[k] for k in queue], b.reads, b.writes, b.twin)
    layout = frame.queries(group)
    actual = [frame.by_id[k] for k in b.cursor.processed]
    available = [e for e in frame.ordered if e.tick < r and e.available <= r]
    require(
        sorted(actual, key=lambda e: (e.tick, e.eid)) == available,
        "successor membership",
    )
    d = observe(actual, layout, b.live, b.reads, b.writes, twin=b.twin)
    source = _canonical(case, canonical, "CA", phase, r, available)
    ca = observe(available, layout, *source)
    b.reads.update(str(i) for row in d["access"] for i in row["reads"])
    b.reference.update(*(ca[k] for k in ("current", "reads", "updated")))
    return {"D": d, "CA": ca}


def check_successor(case, frame, group, b, record, *, canonical=None):
    """Replay from the owner under test, never installing any expected fields."""
    observed = (
        successor(case, frame, group, b, canonical, phase="audit")
        if canonical
        else successor(case, frame, group, b)
    )
    expected = record["post"]["probe"]
    require(
        expected["group"] == group
        and expected["tick"] == frame.tick(group)
        and digest(expected["queries"])
        == digest([asdict(q) for q in frame.queries(group)])
        and all(
            digest(row) == digest(expected["arms"][k]) for k, row in observed.items()
        )
        and digest(b.identity()) == digest(record["boundary"]),
        "parent continuation after fork",
    )


def request(case, frame, group, b, warm, *, canonical=None):
    def prepare(name, events):
        return _canonical(case, canonical, name, phase, r, events)

    r = frame.tick(group)
    prior = b.reference.copy()
    record = {}
    for phase in ("pre", "post"):
        arms = successor(case, frame, group, b, canonical) if phase == "post" else {}
        probe, h, layout = inputs(frame, group, b.cursor, phase, case, warm, prior)
        if phase == "pre":
            arms["D"] = observe(
                h["P"], layout, b.live.fork(), b.reads, b.writes, twin=b.twin
            )
            arms["CA"] = observe(h["A"], layout, *prepare("CA", h["A"]))
        for name, events in (
            ("CP", sorted(h["P"], key=lambda e: (e.tick, e.eid))),
            ("CH", h["H"]),
        ):
            arms[name] = observe(events, layout, *prepare(name, events))
        probe["arms"] = arms
        record[phase] = {"probe": probe, "summary": reduce_probe(probe)}
    record["boundary"] = b.identity()
    record["exposure"] = disorder(h["A"], b.cursor.processed, frame.params, warm, r)
    if frame.unit.schedule != "isolated":
        if group == frame.positions[0]:
            record["midpoint"] = _anchor(case, frame, frame.midpoint)
        if group == frame.positions[-1]:
            end = _anchor(case, frame, group, b.live)
            require(
                all(end[k]["state"] == arms["C" + k]["pin"] for k in ("A", "H")),
                "terminal anchors",
            )
            record["terminal"] = end
    return record


def read_request(case, frame, group, before, record, warm, prior=()):
    """Derive both phases from the bound suffix, independently of any stored success."""
    after, _ = frame.advance(before, frame.tick(group))
    require(digest(asdict(after)) == digest(record["boundary"]["cursor"]), "cursor")
    summaries = []
    for phase, c in (("pre", before), ("post", after)):
        p, h, layout = inputs(frame, group, c, phase, case, warm, prior)
        evidence = record[phase]
        observed = evidence["probe"]
        require(
            digest(p) == digest({k: v for k, v in observed.items() if k != "arms"}),
            "physical probe",
        )
        common = frame.chronological_positions
        chronology = None
        if phase == "post" and group in common:
            chronology = (
                case.chronology[common.index(group)],
                layout,
                group == common[-1],
            )
        summaries.append(checked(observed, evidence["summary"], chronology=chronology))
    last = record["boundary"]
    reference = set(prior).union(
        *(observed["arms"]["CA"][k] for k in ("current", "reads", "updated"))
    )
    require(
        last["reference"] == sorted(reference)
        and last["pin"] == observed["arms"]["D"]["pin"]
        and last["reads"] == summaries[-1]["read_counts"]
        and last["writes"] == summaries[-1]["write_counts"]
        and record["exposure"]
        == disorder(h["A"], after.processed, frame.params, warm, frame.tick(group)),
        "post-score evidence",
    )
    if frame.unit.schedule != "isolated":
        if group == frame.positions[0]:
            mid = record["midpoint"]
            require(
                mid["group"] == frame.midpoint and mid["phase"] == "post_observe",
                "midpoint",
            )
            histories = _cold_histories(frame, frame.midpoint, True)
            require(
                mid["processed"] == digest(words(histories["P"]))
                and all(
                    mid[k]["history"] == digest(words(histories[k])) for k in ("A", "H")
                ),
                "midpoint clock",
            )
        if group == frame.positions[-1]:
            end = record["terminal"]
            require(
                end["phase"] == "post_score"
                and end["group"] == group
                and end["actual"] == last["pin"]
                and end["processed"]
                == digest(words(h["P"]))
                == digest(words(_cold_histories(frame, group, False)["P"]))
                and all(
                    end[k]["state"] == observed["arms"]["C" + k]["pin"]
                    and end[k]["history"] == digest(words(h[k]))
                    for k in ("A", "H")
                ),
                "terminal state",
            )
    return summaries, after


def describe(frame, case):
    p = frame.params
    return {
        "prefix": frame.prefix,
        "mapping": frame.mapping(len(frame.groups) - 1),
        "nominal": {"p": str(p["p"]), "depth": p["d"], "window": p["L"]},
        "disorder": disorder(
            frame.ordered,
            frame.arrivals,
            p,
            Warmup(case.warmup),
            frame.tick(len(frame.groups) - 1),
        ),
    }
