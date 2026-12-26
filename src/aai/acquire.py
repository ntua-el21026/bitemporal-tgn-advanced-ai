"""One untimed point trajectory with live and cold audits (Peppas, Part A v1.3).

All state here is private. The original owner never sees an extra request.
"""

from collections import Counter
from dataclasses import asdict, dataclass, replace

from .assignment import Cursor, disorder, words
from .design import require
from .lineage import digest
from .outcomes import Warmup, checked, context, reduce_probe


def _score(op, layout):
    pin = op.identity()
    scores, access = [], []
    for q in layout:
        values, trace = op.score(q.input)
        require(not trace["writes"] and op.identity() == pin, "mutating score")
        scores.append(list(values))
        access.append(trace)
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
    scores, access = _score(op, layout)
    if twin is not None:
        require(
            twin.identity() == op.identity()
            and digest(_score(twin.fork(), layout)) == digest((scores, access))
            and twin.identity() == op.identity(),
            "detached prediction or live state",
        )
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
        "pin": op.identity(),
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


def restore(case, record, blob):
    if record is None:
        return Boundary(
            case.op.fork(), case.op.fork(), Cursor(), Counter(), Counter(), set()
        )
    item = record["boundary"]
    cur = item["cursor"]
    cursor = Cursor(tuple(cur["processed"]), tuple(cur["pending"]), cur["arrived"])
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


def _anchor(case, frame, group, live=None):
    """Private post-observation midpoint or authentic post-score terminal."""
    r = frame.tick(group)
    inclusive = live is None
    h = frame.history(r, Cursor(), inclusive=inclusive)
    independently = [
        frame.by_id[i]
        for i in frame.arrivals
        if frame.by_id[i].available <= r and (inclusive or frame.by_id[i].tick < r)
    ]
    actual = cold(case, independently)[0].identity()
    if live is not None:
        require(actual == live.identity(), "cold terminal continuation")
    else:
        # Independent private traversal through the original requests up to
        # this cut. Include current-tick arrivals only in this post-observe audit.
        audit, cursor = case.op.fork(), Cursor()
        for i in frame.positions:
            if i >= group:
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
        require(
            key != "A"
            or words(sorted(independently, key=lambda e: (e.tick, e.eid)))
            == words(events),
            "midpoint membership",
        )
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
    return dict(
        group=group,
        phase="post_observe" if inclusive else "post_score",
        actual=actual,
        **pins,
    )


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


def request(case, frame, group, b, warm):
    before = b.cursor
    r = frame.tick(group)
    record = {}
    for phase in ("pre", "post"):
        if phase == "post":
            b.cursor, queue = frame.advance(before, r)
            _update(b.live, [frame.by_id[k] for k in queue], b.reads, b.writes, b.twin)
        probe, h, layout = inputs(
            frame, group, b.cursor, phase, case, warm, b.reference
        )
        owner = b.live if phase == "post" else b.live.fork()
        arms = {"D": observe(h["P"], layout, owner, b.reads, b.writes, twin=b.twin)}
        for name, events in (
            ("CP", sorted(h["P"], key=lambda e: (e.tick, e.eid))),
            ("CA", h["A"]),
            ("CH", h["H"]),
        ):
            arms[name] = observe(events, layout, *cold(case, events))
        probe["arms"] = arms
        record[phase] = {"probe": probe, "summary": reduce_probe(probe)}
    b.reads.update(str(i) for row in arms["D"]["access"] for i in row["reads"])
    b.reference.update(*(arms["CA"][k] for k in ("current", "reads", "updated")))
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
        p, h, _ = inputs(frame, group, c, phase, case, warm, prior)
        evidence = record[phase]
        observed = evidence["probe"]
        require(
            digest(p) == digest({k: v for k, v in observed.items() if k != "arms"}),
            "physical probe",
        )
        summaries.append(checked(observed, evidence["summary"]))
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
            histories = frame.history(
                frame.tick(frame.midpoint), Cursor(), inclusive=True
            )
            require(
                all(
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
