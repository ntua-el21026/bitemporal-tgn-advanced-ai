"""Private CPU recovery and cold verification for the issued point schedules.

Transition and witness semantics follow M. A. Peppas, Part A v1.3. Readers
need only the immutable workload projection. They never install a predictor.
"""

import json
import struct
from base64 import b64decode, b64encode
from contextlib import contextmanager
from copy import copy
from dataclasses import asdict
from hashlib import sha256
from itertools import islice
from time import perf_counter_ns

from ..design import require
from ..evaluation import evaluate
from ..lineage import digest
from ..readback import canonical
from .chunks import collect, freeze
from .policies import Policy, effective, prefix, rules


def _initial(w):
    from ..admission import verify_case

    case = verify_case(w.case)
    if case.namespace == "production":
        from .workload import build

        require(w == build(case, w.schedule), "unbound production workload")
    require(
        case.role == "recovery"
        and (case.model, case.dataset) in (("M1", "collegemsg"), ("M2", "mooc"))
        and case.seed == 27611,
        "recovery owner",
    )
    return case.op


def _ledger(op, w, positions):
    # The ready S0 owner was validated before the run. The suffix is always
    # checked by physical identity, clock and actual model inputs.
    require(
        len(op.events) == len(w.case.op.events) + len(positions), "frozen history size"
    )
    # The live witness checks every warm row. Only the ordered suffix is
    # needed here, and a dict values view can be read from its trailing end.
    actual = [
        effective(e) for e in islice(reversed(op.events.values()), len(positions))
    ]
    actual.reverse()
    require(digest(actual) == prefix(w.events, positions), "ordered effective inputs")


def _stamp(op, w, positions):
    # identity checks live storage before any exporter can rebuild a bad index.
    pin = op.identity()
    _ledger(op, w, positions)
    return {"live": pin, "rng": op._rng, "weights": op.weights_hash}


def _outcome(q, scores):
    value = evaluate(q, scores)
    return {
        "rank": value.rank,
        "rr": value.reciprocal_rank,
        "ties": list(value.tied),
        "signs": list(value.signs),
        "reason": value.reason,
    }


def _score_rows(scorer, queries):
    rows = []
    for q in queries:
        scores, access = scorer.score(q.input)
        require(not access["writes"], "mutating score")
        rows.append(
            {
                "query": asdict(q),
                "scores": list(scores),
                "access": access,
                "outcome": _outcome(q, scores),
            }
        )
    return rows


def _answers(op, queries):
    """Cold scoring remains independent of the service bracket."""
    pin = op.identity()
    rows = _score_rows(op, queries)
    require(pin == op.identity(), "score mutation")
    return rows


def _eligible(answers):
    return sum(a["outcome"]["reason"] is None for a in answers)


def _native(op, w):
    if w.case.model == "M1":
        return {
            "source": sorted(op.op.pending_src.items()),
            "destination": sorted(op.op.pending_dst.items()),
        }
    return {
        "previous": op.op.previous.copy(),
        "sentinel": op.op.dummy,
        "user_clocks": op.op.user_clock.copy(),
        "item_clocks": op.op.item_clock.copy(),
    }


def _history(w, tick, inclusive=False):
    # The cold path has no arrival cursor and shares no policy queue.
    return sorted(
        (
            i
            for i, e in enumerate(w.events)
            if e.available <= tick and (e.tick < tick or inclusive and e.tick == tick)
        ),
        key=lambda i: (w.events[i].tick, w.events[i].eid),
    )


def _cold(w, positions):
    op = w.case.op.fork()
    for i in positions:
        op.step(w.events[i])
    return op


def reference(w):
    """One independent S0 scan and chronological reconstruction per decision."""
    initial = _initial(w).identity()
    groups = collect(w)
    for group in w.groups:
        positions = _history(w, group.tick)
        op = _cold(w, positions)
        groups.append(
            {
                "index": group.index,
                "tick": group.tick,
                "positions": positions,
                "state": _stamp(op, w, positions),
                "answers": _answers(op, group.queries),
            }
        )
    terminal = _native(op, w)
    mid = _history(w, w.midpoint, True)
    require(initial == w.case.op.identity(), "cold owner changed")
    return {
        "workload": w.key,
        "initial": initial,
        "groups": freeze(groups),
        "terminal": terminal,
        "midpoint": {
            "tick": w.midpoint,
            "positions": mid,
            "state": _stamp(_cold(w, mid), w, mid),
        },
    }


@contextmanager
def _clock(parts, field):
    if parts is None:
        yield
        return
    start = perf_counter_ns()
    try:
        yield
    finally:
        parts[field] += perf_counter_ns() - start


_STEP = struct.Struct(">I32s")


def _words(trace):
    """Read each lossless (position, access digest) word without a Python pair list."""
    raw = b64decode(trace, validate=True)
    require(len(raw) % _STEP.size == 0, "truncated application record")
    return _STEP.iter_unpack(raw)


def positions(trace):
    return [i for i, _ in _words(trace)]


class Runtime:
    """One live physical operator and an independent two-entry archive table."""

    def __init__(self, w, op, profile, *, record=True):
        self.w = w
        self.op = op
        self.blobs = {}
        self.profile = (
            dict.fromkeys(("apply", "score", "write", "read", "reset"), 0)
            if profile
            else None
        )
        self.steps = bytearray() if record else None

    def fork(self):
        child = Runtime(self.w, self.op.fork(), False, record=False)
        child.blobs = self.blobs.copy()
        return child

    def apply(self, positions):
        with _clock(self.profile, "apply"):
            for i in positions:
                step = self.op.step(self.w.events[i])
                if self.steps is not None:
                    self.steps.extend(_STEP.pack(i, sha256(canonical(step)).digest()))

    def reset(self):
        with _clock(self.profile, "reset"):
            self.op.identity()
            self.op = self.w.case.op.fork()

    def capture(self, header):
        with _clock(self.profile, "write"):
            live = self.op.identity()
            _ledger(self.op, self.w, header["positions"])
            # Store a complete decoding context. No warm, weight or state
            # dictionary is charged to an uncounted shared parent.
            metadata = canonical(
                {
                    "header": header,
                    "config": self.op.op.config,
                    "dataset": self.w.case.dataset,
                    "live": live,
                }
            )
            blob = len(metadata).to_bytes(8, "big") + metadata + self.op.dump()
            pin = sha256(blob).hexdigest()
            require(pin not in self.blobs, "duplicate checkpoint")
            self.blobs[pin] = blob
            return {"pin": pin, "bytes": len(blob), "live": live}

    def inspect(self, cp, restore):
        with _clock(self.profile, "read"):
            self.op.identity()
            blob = self.blobs[cp["pin"]]
            require(
                len(blob) == cp["bytes"] and sha256(blob).hexdigest() == cp["pin"],
                "damaged checkpoint",
            )
            end = 8 + int.from_bytes(blob[:8], "big")
            info = json.loads(blob[8:end])
            require(
                digest(info)
                == digest(
                    {
                        "header": {
                            k: v
                            for k, v in cp.items()
                            if k not in ("pin", "live", "bytes")
                        },
                        "config": self.op.op.config,
                        "dataset": self.w.case.dataset,
                        "live": cp["live"],
                    }
                ),
                "incorrect checkpoint context",
            )
            restored = self.w.case.op.resume(blob[end:])
            require(restored.identity() == cp["live"], "wrong restored live state")
            _ledger(restored, self.w, cp["positions"])
            if restore:
                self.op = restored

    def drop(self, cp):
        del self.blobs[cp["pin"]]


def _branch(control, effects):
    child = copy(control)
    child.effects = effects
    for name in ("committed", "pending", "deferred", "pool", "actions", "counts"):
        setattr(child, name, getattr(control, name).copy())
    return child


def _midpoint(control):
    """Visit post-observation work privately. Do not repair or issue a request."""
    w = control.w
    child = _branch(control, control.effects.fork())
    child.ingress(w.midpoint, inclusive=True)
    visible = _history(w, w.midpoint, True)
    require(sorted(child.committed + child.pending) == visible, "midpoint membership")
    state = _stamp(child.effects.op, w, child.committed)
    require(
        state == _stamp(_cold(w, child.committed), w, child.committed),
        "private policy midpoint disagrees",
    )
    return {
        "tick": w.midpoint,
        "positions": visible,
        "state": _stamp(_cold(w, visible), w, visible),
        "policy": child.snapshot(),
        "actions": child.actions,
        "committed": state,
    }


class Execution:
    """The ready worker enters ingress exactly once per complete request."""

    def __init__(self, w, config, *, audit=False, profile=False):
        self.w, self.config = w, config
        self.mode = "audit" if audit else "profile" if profile else "minimal"
        self.effects = Runtime(w, w.case.op.fork(), profile)
        self.initial = self.effects.op.identity()
        self.policy = Policy(w, config, self.effects)
        self.groups = collect(w)
        self.last_state = None
        self.midpoint = None
        self.prepared = None

    def prepare(self):
        p = self.policy
        require(
            self.prepared is None and p.group < len(self.w.groups),
            "bad ingress boundary",
        )
        r = self.w.groups[p.group].tick
        require(
            self.effects.op.identity()
            == (self.last_state["live"] if self.last_state else self.initial),
            "lost live continuation",
        )
        self.effects.steps = bytearray()
        if self.mode == "audit" and self.midpoint is None and r > self.w.midpoint:
            self.midpoint = _midpoint(p)
        p.ingress(r)
        snapshot = p.snapshot()
        if self.mode == "audit":
            # The fork checks the live source before and after detachment,
            # disjoint storage and the child's identity before its first read.
            detached, pin = self.effects.op.fork_with_identity()
            _ledger(detached, self.w, p.committed)
        else:
            pin = self.effects.op.identity()
        self.prepared = {"policy": snapshot, "state": pin}

    def serve(self, finished=None):
        require(self.prepared is not None, "missing ingress")
        p, fx = self.policy, self.effects
        require(
            digest(self.prepared)
            == digest({"policy": p.snapshot(), "state": fx.op.identity()}),
            "changed prepared service",
        )
        group = self.w.groups[p.group]
        p.repair()
        state = _stamp(fx.op, self.w, p.committed)
        before = p.snapshot()
        with _clock(fx.profile, "score"):
            # For a single owner, _stamp and the check immediately below
            # already enclose only read-only projections and scoring. Each
            # score also has its own before/after storage and RNG guards.
            if self.mode == "audit":
                scorer, pin = fx.op.fork_with_identity()
                require(pin == state["live"], "changed audit source")
                answers = _score_rows(scorer, group.queries)
                require(pin == scorer.identity(), "detached score mutation")
                del scorer
            else:
                answers = _score_rows(fx.op, group.queries)
        require(
            before == p.snapshot() and state["live"] == fx.op.identity(),
            "changed scored state",
        )
        if finished and p.group + 1 == len(self.w.groups):
            finished()
        p.finish(_eligible(answers))
        self.groups.append(
            {
                "index": group.index,
                "tick": group.tick,
                "state": state,
                "answers": answers,
                "prepared": self.prepared,
                "post": p.snapshot(),
                "actions": p.actions,
                "steps": b64encode(fx.steps).decode("ascii"),
            }
        )
        self.last_state = state
        self.prepared = None

    def complete(self, finished=None, progress=None):
        while self.policy.group < len(self.w.groups):
            if self.prepared is None:
                self.prepare()
            self.serve(finished)
            if progress:
                progress(self.policy.counts["queries"])
        p = self.policy
        require(
            self.initial == self.w.case.op.identity()
            and self.last_state["live"] == self.effects.op.identity(),
            "authentic terminal state",
        )
        return {
            "workload": self.w.key,
            "policy": p.policy,
            "pool_bytes": self.config["pool_bytes"],
            "config": self.config,
            "mode": self.mode,
            "initial": self.initial,
            "groups": freeze(self.groups),
            "counts": p.counts,
            "profile": self.effects.profile,
            "terminal": {
                "native": _native(self.effects.op, self.w),
                "policy": p.snapshot(),
                "state": self.last_state,
                "delayed": [
                    i
                    for i, e in enumerate(self.w.events)
                    if e.available > self.w.groups[-1].tick
                ],
            },
            "midpoint": self.midpoint,
        }


def run(
    w,
    policy,
    pool_bytes,
    *,
    audit=False,
    profile=False,
    started=None,
    finished=None,
    progress=None,
):
    """Start at a ready S0. Only an untimed verifier scores on disposable copies."""
    _initial(w)
    require(not (audit and profile), "audit/profile conflation")
    config = rules(w, policy, pool_bytes)
    from ..operators.live import session

    if started:
        started()
    # Charge all preparation of literal words and private forks to service.
    # The independent cold reference never enters this context.
    with session(w.case.op.op, None, warm=True, fork=True, recovery=True):
        return Execution(w, config, audit=audit, profile=profile).complete(
            finished, progress
        )


def _sizing(w, stride, budget):
    # No predictions or comparative timing. The exact sequence of admissible
    # batches, reapplications and checkpoint creations is still obligatory.
    fx = Runtime(w, w.case.op.fork(), False, record=False)
    p = Policy(w, rules(w, "B", budget, stride=stride), fx)
    sizes = []
    for group in w.groups:
        p.ingress(group.tick)
        p.repair()
        sizes.extend(a["entry"]["bytes"] for a in p.actions if a["action"] == "write")
        p.finish(0)
    return {
        "schedule": w.schedule,
        "workload": w.key,
        "stride": stride,
        "sizes": sizes,
        "oversize": p.counts["oversize"],
        "staged_peak": p.counts["peak_staged_archive_bytes"],
        "retained_peak": p.counts["peak_pool_bytes"],
    }


def _sizing_frame(workloads):
    """Freeze a route's D_bytes before comparison. No outcome enters this decision."""
    seq = tuple(workloads.values() if isinstance(workloads, dict) else workloads)
    by_schedule = {w.schedule: w for w in seq}
    require(
        len(by_schedule) == len(seq) > 0 and len({w.case.key for w in seq}) == 1,
        "one recovery route required",
    )
    target = "R04" if seq[0].case.model == "M1" else "R08"
    dev = seq[0].case.namespace == "development"
    enrolled = {f"R{i:02}" for i in (range(1, 5) if target == "R04" else range(5, 9))}
    require(
        set(by_schedule) == enrolled or dev and set(by_schedule) == {target},
        "sizing schedule coverage",
    )
    w = by_schedule[target]
    baseline = rules(w, "B", 0)["stride"]
    strides = tuple(dict.fromkeys((baseline, 1024, 64, 128, 256)))
    return seq, w, baseline, strides


def size(workloads):
    """Measure serialization on the sizing schedule and check all route schedules."""
    seq, w, baseline, strides = _sizing_frame(workloads)
    _initial(w)
    # An unbounded byte allowance here observes complete entries before the
    # route budget exists. The two-slot FIFO limit still applies.
    passes = [_sizing(w, s, 2**63 - 1) for s in strides]
    maximum = max((n for p in passes for n in p["sizes"]), default=0)
    require(maximum > 0, "empty sizing pass")
    pool = 2 * maximum
    checks = [_sizing(item, baseline, pool) for item in seq]
    return {
        "owner": w.case.key,
        "format": rules(w, "B", pool)["format"],
        "d_bytes": maximum,
        "pool_bytes": pool,
        "sizing": passes,
        "checks": checks,
        "sufficient": all(not c["oversize"] for c in checks),
        "within_entry_maximum": all(
            max(c["sizes"], default=0) <= maximum for c in checks
        ),
    }


class _Readback:
    """Recompute policy work from physical rows and serialized creation receipts."""

    def __init__(self):
        self.pins = set()

    def begin(self, row):
        self.writes = iter(
            [a["entry"] for a in row["actions"] if a["action"] == "write"]
        )
        self.steps = []

    def capture(self, header):
        cp = next(self.writes, None)
        require(
            cp is not None
            and digest(header) == digest({k: cp[k] for k in header})
            and cp["pin"] not in self.pins,
            "unbound checkpoint creation",
        )
        self.pins.add(cp["pin"])
        return {k: cp[k] for k in ("pin", "live", "bytes")}

    def inspect(self, cp, restore):
        require(cp["pin"] in self.pins, "lost checkpoint")

    def drop(self, cp):
        self.pins.remove(cp["pin"])

    def reset(self):
        # The controller logs the restoration itself. There is no model
        # materialization in this readback.
        require(not self.pins, "uninspected prefix at S0 restore")

    def apply(self, positions):
        self.steps.extend(positions)


def _check_answers(group, answers):
    require(len(answers) == len(group.queries), "query support")
    for q, a in zip(group.queries, answers, strict=True):
        require(
            digest(asdict(q)) == digest(a["query"])
            and not a["access"]["writes"]
            and digest(_outcome(q, a["scores"])) == digest(a["outcome"]),
            "score layout, ties or rank",
        )
    return _eligible(answers)


def _check_midpoint(p, mid, reference):
    w = p.w
    child = _branch(p, _Readback())
    child.effects.pins = {cp["pin"] for cp in p.pool}
    child.effects.begin(mid)
    child.ingress(w.midpoint, inclusive=True)
    require(
        mid["tick"] == w.midpoint
        and mid["positions"]
        == _history(w, w.midpoint, True)
        == sorted(child.committed + child.pending)
        and digest(child.snapshot()) == digest(mid["policy"])
        and digest(child.actions) == digest(mid["actions"])
        and digest({k: mid[k] for k in ("tick", "positions", "state")})
        == digest(reference)
        and (child.pending or mid["state"] == mid["committed"]),
        "private midpoint",
    )


def verify(
    w, policy, pool_bytes, measured, audit, reference, *, exposure=None, references=None
):
    """Fail closed on an absent answer, changed queue, wrong branch or altered support."""
    config = rules(w, policy, pool_bytes)
    require(
        measured["mode"] in ("minimal", "profile")
        and audit["mode"] == "audit"
        and measured["initial"]
        == audit["initial"]
        == reference["initial"]
        == w.case.decision["live"]["initial"]
        and measured["midpoint"] is None
        and audit["midpoint"] is not None
        and reference["workload"] == w.key
        and audit["profile"] is None,
        "measurement roles",
    )
    for item in (measured, audit):
        require(
            item["config"] == config
            and item["policy"] == policy
            and item["pool_bytes"] == pool_bytes
            and item["workload"] == w.key
            and len(item["groups"]) == len(w.groups),
            "service configuration",
        )
    if measured["mode"] == "profile":
        profile = measured["profile"]
        require(
            set(profile) == {"apply", "score", "write", "read", "reset"}
            and all(type(v) is int and v >= 0 for v in profile.values()),
            "profile scope",
        )
    else:
        require(measured["profile"] is None, "profile in minimal timing")
    from .ledger import Access, Ledger

    ledger = Ledger(w, config, access=Access(w))
    p = Policy(w, config, _Readback())
    midpoint = False
    cold = reference["groups"]
    if references is not None:
        cold = cold.reference_words(references)
    for g, row, rep, ref in zip(
        w.groups, measured["groups"], audit["groups"], cold, strict=True
    ):
        if not midpoint and g.tick > w.midpoint:
            _check_midpoint(p, audit["midpoint"], reference["midpoint"])
            midpoint = True
        require(digest(row) == digest(rep), "private traversal changed")
        p.effects.begin(row)
        p.ingress(g.tick)
        require(
            digest(p.snapshot()) == digest(row["prepared"]["policy"]),
            "pre-repair backlog",
        )
        p.repair()
        if references is None:
            matches = (
                row["tick"] == ref["tick"]
                and row["index"] == ref["index"]
                and p.committed == ref["positions"]
                and digest(row["state"]) == digest(ref["state"])
                and digest(row["answers"]) == digest(ref["answers"])
            )
        else:
            matches = ref == digest(
                [row["tick"], row["index"], p.committed, row["state"], row["answers"]]
            )
        require(
            matches
            and row["tick"] == g.tick
            and row["index"] == g.index
            and p.committed == _history(w, g.tick)
            and digest(p.actions) == digest(row["actions"]),
            "incorrect service",
        )
        eligible = _check_answers(g, row["answers"])
        ledger.check(g, row, p.effects.steps, eligible, words=_words(row["steps"]))
        p.finish(eligible)
        require(digest(p.snapshot()) == digest(row["post"]), "post-score accounting")
    terminal = {
        "native": reference["terminal"],
        "policy": p.snapshot(),
        # Projected scores and state must match the cold owner before this point.
        "state": ref["state"] if references is None else row["state"],
        "delayed": [
            i for i, e in enumerate(w.events) if e.available > w.groups[-1].tick
        ],
    }
    require(
        midpoint
        and digest(measured["terminal"])
        == digest(terminal)
        == digest(audit["terminal"])
        and digest(p.counts) == digest(measured["counts"]) == digest(audit["counts"]),
        "terminal state or totals",
    )
    result = ledger.finish(measured)
    if exposure is not None and result is not None:
        exposure.update(result)
    return p.counts


def _creation_count(w, stride):
    """Independently count equal-availability batches split by point scores."""
    from collections import Counter

    end = w.groups[-1].tick
    scores = {g.tick for g in w.groups}
    batches = Counter(
        (e.available, e.tick == e.available and e.tick in scores)
        for e in w.events
        if e.tick < end and e.available <= end
    )
    admitted = created = 0
    for key in sorted(batches):
        following = admitted + batches[key]
        created += following // stride > admitted // stride
        admitted = following
    return created


def verify_size(workloads, result):
    """Validate the fixed byte limit and every schedule against signed size operands."""
    seq, w, baseline, strides = _sizing_frame(workloads)
    sizes = result["sizing"]
    maximum = max((n for p in sizes for n in p["sizes"]), default=0)
    pool = 2 * maximum
    require(
        maximum == result["d_bytes"]
        and pool == result["pool_bytes"]
        and pool > 0
        and result["owner"] == w.case.key
        and result["format"] == rules(w, "B", pool)["format"],
        "sizing maximum or representation",
    )
    for item, s, sample in [
        *((w, s, p) for s, p in zip(strides, sizes, strict=True)),
        *((item, baseline, c) for item, c in zip(seq, result["checks"], strict=True)),
    ]:
        require(
            sample["schedule"] == item.schedule
            and sample["workload"] == item.key
            and sample["stride"] == s
            and len(sample["sizes"]) == _creation_count(item, s)
            and all(type(n) is int and 0 < n <= pool for n in sample["sizes"])
            and sample["oversize"] == 0
            and 0 <= sample["retained_peak"] <= pool
            and sample["retained_peak"]
            <= sample["staged_peak"]
            <= pool + max(sample["sizes"], default=0),
            "invalid sizing observation",
        )
    require(
        result["sufficient"] is True
        and result["within_entry_maximum"]
        is all(max(c["sizes"], default=0) <= maximum for c in result["checks"]),
        "byte limit or individual maxima",
    )
    return pool


def _arrival_rows(w):
    # The diagnostic rule has no repair. Visit earlier deferred positions first.
    arrival = sorted(
        range(len(w.events)), key=lambda i: (w.events[i].available, w.events[i].eid)
    )
    offset = 0
    pending = []
    for group in w.groups:
        start = offset
        while (
            offset < len(arrival) and w.events[arrival[offset]].available <= group.tick
        ):
            offset += 1
        ordered = pending + arrival[start:offset]
        pending = [i for i in ordered if w.events[i].tick >= group.tick]
        yield group, [i for i in ordered if w.events[i].tick < group.tick], pending


def _diagnostic(w):
    owner = w.case.op.fork()
    rows = collect(w)
    served = 0
    processed = []
    for group, delta, pending in _arrival_rows(w):
        before = owner.identity()
        for i in delta:
            owner.step(w.events[i])
        processed.extend(delta)
        served += len(group.queries)
        rows.append(
            {
                "tick": group.tick,
                "prepared": before,
                "pending": pending,
                "processed": processed.copy(),
                "canonical": _history(w, group.tick),
                "state": _stamp(owner, w, processed),
                "answers": _answers(owner, group.queries),
            }
        )
    return {
        "status": "completed",
        "served": served,
        "groups": freeze(rows),
    }


def _native_late(w):
    """The registered native control is a separate late-input architecture probe.

    Exercise the actual TGB encoder or the two JODIE RNN inputs. Use only a
    detached, already-warm endpoint pair and a generated zero carrier. The
    three synthetic offsets follow the 1, 3, 2 second challenge of Peppas.
    """
    import torch

    from ..operators import Event

    op = w.case.op.fork()
    event = next(iter(op.events.values()))
    first = max(op.events) + 1
    base = max(op.events.extrema)
    fixture = [
        Event(
            first + i,
            event.src,
            event.dst,
            base + t * w.ticks_per_second,
            base + a * w.ticks_per_second,
            (0.0,) * len(event.feature),
        )
        for i, (t, a) in enumerate(((1, 1), (3, 3), (2, 4)))
    ]
    for e in fixture[:-1]:
        op.step(e)
    observed = {}

    def hook(label, index):
        def capture(_, args):
            observed.setdefault(label, []).extend(args[index].flatten().tolist())

        return capture

    if w.case.model == "M1":
        layers = [(op.op.memory.time_enc, hook("elapsed", 0))]
    else:

        def recurrent(name):
            def capture(_, args):
                observed[name] = args[0][:, op.op.d].tolist()

            return capture

        layers = [
            (op.op.net.user_rnn, recurrent("user")),
            (op.op.net.item_rnn, recurrent("item")),
        ]
    handles = [layer.register_forward_pre_hook(fn) for layer, fn in layers]
    reason = None
    try:
        with torch.no_grad():
            op.step(fixture[-1])
    except NotImplementedError:
        reason = "unsupported native late update"
    except AssertionError as exc:
        if "update memory to time in the past" not in str(exc):
            raise
        reason = "native monotonicity guard"
    finally:
        for handle in handles:
            handle.remove()
    return {
        "status": "unsupported" if reason else "accepted",
        "reason": reason,
        "served": 0,
        "groups": [],
        "offsets": [1, 3, 2],
        "inputs": observed,
        "updated": None if reason else op.identity(),
    }


def comparison(w, role):
    initial = _initial(w).identity()
    require(role in ("diagnostic", "native"), "untimed role")
    result = _diagnostic(w) if role == "diagnostic" else _native_late(w)
    require(initial == w.case.op.identity(), "untimed owner")
    return {"workload": w.key, "initial": initial, "role": role, **result}


def verify_comparison(w, role, result):
    """An unsupported native result contributes no prediction or policy cost."""
    import struct

    require(
        result["workload"] == w.key
        and result["role"] == role
        and result["initial"] == w.case.decision["live"]["initial"],
        "comparison owner",
    )
    if role == "native":
        require(
            not result["groups"]
            and not result["served"]
            and result["offsets"] == [1, 3, 2],
            "native support",
        )
        if result["status"] == "unsupported":
            require(
                result["reason"]
                in ("unsupported native late update", "native monotonicity guard")
                and result["updated"] is None,
                "native rejection",
            )
            return result["status"]
        require(
            result["status"] == "accepted"
            and result["reason"] is None
            and len(result["updated"]) == 64,
            "native outcome",
        )
        if w.case.model == "M1":
            require(-1.0 in result["inputs"]["elapsed"], "native signed TGN age")
        else:
            config = w.case.config if hasattr(w.case, "config") else w.case.op.op.config
            scaler = config["scaler"]
            for name in ("user", "item"):
                delay = (
                    -scaler[name + "_mean_plus_one_seconds"]
                    / scaler[name + "_std_seconds"]
                )
                expected = struct.unpack("f", struct.pack("f", delay))[0]
                require(result["inputs"][name] == [expected], "native signed JODIE age")
    else:
        require(
            role == "diagnostic" and result["status"] == "completed",
            "diagnostic outcome",
        )
        processed = []
        pin = result["initial"]
        served = 0
        for row, (group, delta, pending) in zip(
            result["groups"], _arrival_rows(w), strict=True
        ):
            processed.extend(delta)
            require(
                row["tick"] == group.tick
                and row["processed"] == processed
                and row["prepared"] == pin
                and row["pending"] == pending
                and row["canonical"] == sorted(processed) == _history(w, group.tick),
                "diagnostic order",
            )
            pin = row["state"]["live"]
            _check_answers(group, row["answers"])
            served += len(row["answers"])
        require(served == result["served"], "diagnostic service count")
    return result["status"]
