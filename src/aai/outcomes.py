"""Private per-request reductions for RQ1–RQ3, following Peppas, Part A v1.3.

Each probe contains a common physical group and four independently executed
operands. Readback recomputes all comparisons from the lossless observations.
Only aggregate derivatives belong in a public table.
"""

import math
from collections import Counter
from dataclasses import asdict
from itertools import pairwise
from statistics import correlation

from .design import require
from .evaluation import Point, evaluate, in_band, queries
from .exposure import (
    compare_state,
    dependency,
    differences_read,
    divergence_sets,
    lookup_changes,
    potential_differences_read,
    retrieval_sets,
    state_counts,
)
from .lineage import digest
from .readback import compare_chronology
from .temporal import tick

__all__ = [
    "Warmup",
    "association",
    "checked",
    "compact",
    "context",
    "dependency",
    "reduce_probe",
    "runs",
    "stratify",
    "trace",
    "validate",
]

ARMS = ("D", "CP", "CA", "CH")
HEURISTICS = ("edgebank", "frequency")


class Warmup:
    """Reusable directed activity and history through validation, without held-out data."""

    def __init__(self, events):
        self.edges = set()
        self.source = Counter()
        self.destination = Counter()
        self.last = {}
        for e in events:
            self.edges.add((e.src, e.dst))
            self.source[e.src] += 1
            self.destination[e.dst] += 1
            self.last[e.dst] = max(e.tick, self.last.get(e.dst, e.tick))


def context(warmup, events, available_ids, queries):
    """Two causally lawful heuristic baselines and evaluator-only physical strata.

    Physical repetition includes every strictly prior interaction. The causal
    heuristics receive only W and chronological A, even at the pre-ingest probe.
    """
    w = warmup if isinstance(warmup, Warmup) else Warmup(warmup)
    r = queries[0].input.decision_time
    available = set(available_ids)
    earlier, visible = set(), set()
    frequency = Counter()
    recent, target = {}, {}
    for e in events:
        if e.tick < r:
            earlier.add((e.src, e.dst))
            if e.event_id in available:
                visible.add((e.src, e.dst))
                frequency[e.dst] += 1
                recent[e.dst] = max(e.tick, recent.get(e.dst, e.tick))
        elif e.tick == r:
            target[e.event_id] = e
    require(len(available) == len(available_ids) == frequency.total(), "causal history")
    require(set(target) == {q.event_id for q in queries}, "incomplete physical group")
    scores = {k: [] for k in HEURISTICS}
    counts = Counter(e.src for e in target.values())
    strata = []
    for q in queries:
        e = target[q.event_id]
        require(
            (e.src, e.dst, e.tick) == (q.input.source, q.target, q.input.decision_time),
            "physical target mismatch",
        )
        src, dst = e.src, e.dst
        scores["edgebank"].append(
            [
                int((src, node) in w.edges or (src, node) in visible)
                for node in q.input.candidates
            ]
        )
        keys = [
            (
                w.destination[node] + frequency[node],
                recent.get(node, w.last.get(node, 0)),
            )
            for node in q.input.candidates
        ]
        ordinal = {v: i for i, v in enumerate(sorted(set(keys)))}
        scores["frequency"].append([ordinal[k] for k in keys])
        strata.append(
            {
                "query_id": q.query_id,
                "repeat": (src, dst) in earlier or (src, dst) in w.edges,
                "warm_source": w.source[src],
                "warm_destination": w.destination[dst],
                "multiplicity": counts[src],
                "tied": len(target) > 1,
            }
        )
    return scores, strata


PARTITION = ("incidence_only", "other", "overlap")


class _Summary(dict):
    """Keep edits and deserialized claims outside the local reduction chain."""


def validate(summary):
    require(
        type(summary) is _Summary
        and getattr(summary, "_binding", None) == (id(summary), digest(summary)),
        "changed or unverified group summary",
    )
    return summary


def compact(summary):
    """Retain the checked group operands for grid calculations in this process only."""
    validate(summary)
    require(summary["phase"] == "post", "only post-score data enter primary grids")
    fields = (
        "_operand",
        "group",
        "tick",
        "layout_id",
        "phase",
        "nodes",
        "affected",
        *PARTITION,
        "dataset",
        "model",
        "regime",
        "schedule",
        "training_seed",
        "arrival_seed",
        "offered",
        "eligible",
        "weight",
        "delta_sum",
    )
    reduced = _Summary({k: summary[k] for k in fields})
    reduced._binding = (id(reduced), digest(reduced))
    return reduced


def checked(probe, stored, *, chronology=None):
    """Revalidate the observations, including C(P) against C(A), before reuse."""
    current = reduce_probe(probe)
    require(digest(current) == digest(stored), "summary differs from its observations")
    if chronology is not None:
        reference, layout, terminal = chronology
        require(
            probe["phase"] == "post"
            and probe["regime"] == "no_delay"
            and current["layout_id"] == digest([asdict(q) for q in layout]),
            "incomparable chronological query",
        )
        compare_chronology(
            reference, probe["group"], probe["history"]["P"], layout, probe["arms"]
        )
        current.update(historical_queries=len(layout), historical_terminal=terminal)
        current._binding = (id(current), digest(current))
    return current


def _histories(probe):
    h = probe["history"]
    require(
        set(h) == {"P", "A", "H"} and set(probe["arms"]) == set(ARMS),
        "four-arm comparison",
    )
    r = tick(probe["tick"])

    def scan(rows):
        result = []
        for eid, t, a in rows:
            require(
                type(eid) is int and eid > 0 and tick(t) < r and t <= tick(a) <= r,
                "unlawful effective time",
            )
            result.append((eid, t, a))
        require(
            len(result) == len({row[0] for row in result}), "duplicate history identity"
        )
        return result

    p, a, hind = (scan(h[k]) for k in ("P", "A", "H"))

    def canonical(rows):
        return sorted(rows, key=lambda x: (x[1], x[0]))

    require(
        set(p) <= set(a) <= set(hind) and canonical(a) == a and canonical(hind) == hind,
        "P/A/H membership or order",
    )
    require(
        all(t == a for _, t, a in set(hind) - set(a)), "unavailable hindsight clock"
    )
    expected = {"D": p, "CP": canonical(p), "CA": a, "CH": hind}
    for arm, rows in probe["arms"].items():
        require(scan(rows["history"]) == expected[arm], f"{arm} effective history")
    require(probe["phase"] in ("pre", "post"), "request phase")
    if probe["phase"] == "post":
        require(expected["CP"] == a, "post-ingestion backlog")
        if _no_delay(probe):
            require(p == a == hind, "chronological no-delay control")
    return len(p), len(a), len(hind)


def _no_delay(probe):
    return probe.get("control") == "no_delay" or probe.get("regime") == "no_delay"


def _layouts(probe):
    rows = probe["queries"]
    points = [
        Point(q["event_id"], q["input"]["source"], q["target"], probe["tick"])
        for q in rows
    ]
    rebuilt = queries(points, probe["catalog"])
    require(
        digest([asdict(q) for q in rebuilt]) == digest(rows),
        "candidate order, target or mask",
    )
    require(
        all(0 <= p.source < probe["nodes"] for p in points)
        and max(probe["catalog"]) < probe["nodes"],
        "query owner outside map",
    )
    return rebuilt


def _arm_outcome(q, scores):
    observed = evaluate(q, scores)
    negatives = [
        v
        for cid, v, m in zip(q.input.candidates, scores, q.mask, strict=True)
        if cid != q.target and not m
    ]
    pos = q.input.candidates.index(q.target)
    greater = sum(x > scores[pos] for x in negatives)
    ties = 1 + len(observed.tied)
    row = {
        "rank": observed.rank,
        "rr": observed.reciprocal_rank,
        "reason": observed.reason,
        "signs": list(observed.signs),
        "tied": list(observed.tied),
        "greater": greater,
        "margin": scores[pos] - max(negatives) if negatives else None,
        "distinct": len(set(negatives + [scores[pos]])),
        "tie_mass": ties / (1 + len(negatives)),
    }
    for k in (1, 10):
        row[f"top{k}"] = max(0.0, min(1.0, (k - greater) / ties)) if negatives else None
    return row


def _equal(left, right, a, b):
    require(
        all(in_band(x, y) for x, y in zip(left, right, strict=True))
        and all(a[k] == b[k] for k in ("rank", "signs", "tied", "reason")),
        "equal-history prediction failure",
    )


def _responses(probe, layout, state):
    arms = probe["arms"]
    heuristic = probe["heuristics"]
    n = len(layout)
    require(
        set(heuristic) == set(HEURISTICS)
        and len(probe["strata"]) == n
        and all(len(arms[k]["scores"]) == len(arms[k]["access"]) == n for k in ARMS)
        and all(len(v) == n for v in heuristic.values()),
        "incomplete group",
    )
    for j, q in enumerate(layout):
        strata = probe["strata"][j]
        require(strata["query_id"] == q.query_id, "misaligned strata")
        scores = {arm: arms[arm]["scores"][j] for arm in ARMS}
        summary = {k: _arm_outcome(q, s) for k, s in scores.items()}
        for k in HEURISTICS:
            summary[k] = _arm_outcome(q, heuristic[k][j])
        d, cp, ca, ch = [summary[k]["rr"] for k in ARMS]
        if probe["phase"] == "post":
            _equal(scores["CP"], scores["CA"], summary["CP"], summary["CA"])
            if _no_delay(probe):
                _equal(scores["D"], scores["CA"], summary["D"], summary["CA"])
        reads = {
            k: differences_read(arms[k]["access"][j], state["changed"])
            for k in ("D", "CA")
        }
        # A retrieval discrepancy belongs only to the query that made the lookup.
        access = {k: arms[k]["access"][j] for k in ("D", "CA")}
        potential = {
            k: potential_differences_read(tr, state["changed"])
            for k, tr in access.items()
        }
        for owner in sorted(lookup_changes(access["D"], access["CA"]), key=int):
            for k, tr in access.items():
                if owner in tr["retrieved"] or "neighbors" in tr["components"].get(
                    owner, ()
                ):
                    reads[k].append([int(owner), "retrieved"])
        moved = scores["D"] != scores["CA"]
        outcome = {
            "query_id": q.query_id,
            "event_id": q.event_id,
            "target": q.target,
            "weight": q.weight,
            "outcomes": summary,
            "strata": strata,
            "reason": summary["CA"]["reason"],
            "score_changed": moved,
            "score_max_abs": max(
                abs(x - y) for x, y in zip(scores["D"], scores["CA"], strict=True)
            ),
            "reads": reads,
            "potential_reads": potential,
            "changed_read": bool(reads["CA"] or reads["D"]),
        }
        if d is not None:
            delta = d - ca
            order, backlog, absence = d - cp, cp - ca, ca - ch
            require(
                math.isclose(
                    math.fsum((order, backlog, absence)), d - ch, abs_tol=1e-14
                ),
                "signed decomposition",
            )
            outcome.update(
                delta=delta,
                order=order,
                backlog=backlog,
                absence=absence,
                hindsight=d - ch,
                rank_changed=d != ca,
                score_only=moved and d == ca,
                tied_changed=summary["D"]["tied"] != summary["CA"]["tied"],
            )
            for k in ("top1", "top10"):
                actual, reference = summary["D"][k], summary["CA"][k]
                outcome[k] = {
                    "delta": actual - reference,
                    "entry": actual == 1 and reference == 0,
                    "exit": reference == 1 and actual == 0,
                }
        yield outcome


def reduce_probe(probe):
    """Derive one phase from its physical log, owner states, layout and original vectors."""
    processed, available, historical = _histories(probe)
    n = probe["nodes"]
    model = probe["model"]
    require(
        type(n) is int and n > 0 and model in {"M1", "M2", "M3", "M4", "M5"},
        "unknown model or catalog",
    )
    layout = _layouts(probe)
    arms = probe["arms"]
    ca, d = arms["CA"], arms["D"]
    state = compare_state(d["state"], ca["state"], n, model)
    # Validate state coverage, shapes and finite words even in the counterfactual arms.
    for arm in ("CH", "CP"):
        audit = compare_state(
            arms[arm]["state"], ca["state"], n, model, collect_errors=False
        )
        if arm == "CP" and probe["phase"] == "post":
            require(
                not audit["affected"]
                and not audit["ownerless"]
                and arms[arm]["access"] == ca["access"],
                "C(P) differs from C(A)",
            )
    if probe["phase"] == "post" and _no_delay(probe):
        require(
            not state["affected"]
            and not state["ownerless"]
            and d["access"] == ca["access"],
            "no-delay state mismatch",
        )
    for arm in arms.values():
        require(
            all(
                type(i) is int and 0 <= i < n
                for key in ("reads", "updated", "current")
                for i in arm[key]
            ),
            "out-of-map owner",
        )
        require(
            set(arm["current"]) == {i for tr in arm["access"] for i in tr["reads"]}
            and all(not tr["writes"] for tr in arm["access"]),
            "read-only score access",
        )
    # Retain retrieval changes independently of whether a recurrent field exists.
    lookup_owners, retrieval, ordered = set(), set(), set()
    for x, y in zip(d["access"], ca["access"], strict=True):
        support, differing = retrieval_sets(x, y)
        lookup_owners.update(map(int, support))
        retrieval.update(differing)
        ordered.update(lookup_changes(x, y))
    require(all(0 <= owner < n for owner in lookup_owners), "lookup outside map")
    if lookup_owners or retrieval:
        changed = state["changed"]
        for owner in retrieval:
            require(
                0 <= int(owner) < n and int(owner) in lookup_owners,
                "invalid retrieval owner",
            )
            changed[owner] = sorted([*changed.get(owner, []), "retrieved"])
        state.update(
            state_counts(
                changed,
                state["applicable"] | {"retrieved": len(lookup_owners)},
            )
        )
    require(
        set(map(int, ordered)) <= lookup_owners, "unsupported neighborhood comparison"
    )
    state.update(
        lookup_owners=sorted(map(str, lookup_owners)),
        lookup_changed=sorted(ordered),
        lookup_support=len(lookup_owners),
        lookup_count=len(ordered) if lookup_owners else None,
    )
    exposed = (
        set(ca["reads"])
        | set(ca["updated"])
        | set(ca["current"])
        | set(probe.get("warm_nodes", ()))
        | set(probe.get("prior_reads", ()))
    )
    require(
        all(type(i) is int and 0 <= i < n for i in exposed),
        "exposure outside node catalog",
    )
    changed = set(map(int, state["changed"]))
    rows = list(_responses(probe, layout, state))
    valid = [q for q in rows if q["reason"] is None]
    changed_reads = {i for q in rows for i, _ in q["reads"]["CA"]}
    result = _Summary(
        {
            k: probe[k]
            for k in (
                "dataset",
                "model",
                "training_seed",
                "arrival_seed",
                "regime",
                "schedule",
                "group",
                "tick",
                "phase",
                "nodes",
            )
            if k in probe
        }
    )
    result.update(
        state,
        processed=processed,
        available=available,
        historical=historical,
        queued=available - processed,
        absent=historical - available,
        exposed=len(exposed),
        affected_exposed=len(exposed & changed),
        current=len(set(ca["current"])),
        changed_reads=len(changed_reads),
        potential_changes=len({i for q in rows for i, _ in q["potential_reads"]["CA"]}),
        read_counts=d["read_counts"],
        write_counts=d["write_counts"],
        layout_id=digest(probe["queries"]),
        queries=rows,
        offered=len(rows),
        eligible=len(valid),
        weight=math.fsum(q["weight"] for q in valid),
        gains=sum(q["delta"] > 0 for q in valid),
        losses=sum(q["delta"] < 0 for q in valid),
        unchanged=sum(q["delta"] == 0 for q in valid),
        gain_sum=math.fsum(q["weight"] * max(q["delta"], 0) for q in valid),
        loss_sum=math.fsum(q["weight"] * min(q["delta"], 0) for q in valid),
        absolute_sum=math.fsum(q["weight"] * abs(q["delta"]) for q in valid),
    )
    for k in ("delta", "order", "backlog", "absence", "hindsight"):
        result[k + "_sum"] = math.fsum(q["weight"] * q[k] for q in valid)
    for k in ("score_changed", "rank_changed", "score_only", "tied_changed"):
        result[k] = sum(q[k] for q in valid)
    for arm in (*ARMS, *HEURISTICS):
        result[arm + "_sum"] = math.fsum(
            q["weight"] * q["outcomes"][arm]["rr"] for q in valid
        )
    result["_operand"] = digest(probe)
    result._binding = (id(result), digest(result))
    return result


def _series(groups, *, continuous=False):
    rows = [validate(g) for g in groups]
    require(
        rows and all(g["phase"] == "post" for g in rows),
        "ordinary post-score groups required",
    )
    require(
        all(
            a["tick"] < b["tick"] and a["group"] < b["group"] for a, b in pairwise(rows)
        ),
        "duplicate or disordered probe",
    )
    for key in (
        "dataset",
        "model",
        "training_seed",
        "arrival_seed",
        "regime",
        "schedule",
        "nodes",
    ):
        require(
            all(g.get(key) == rows[0].get(key) for g in rows), "mixed trace identities"
        )
    if continuous:
        require(
            rows[0]["schedule"] in ("original", "dense"),
            "isolated children have no continuous duration",
        )
    return rows


def association(x, y):
    """Spearman correlation on complete decisions, with midranks for ties."""
    require(
        len(x) == len(y) and all(math.isfinite(z) for seq in (x, y) for z in seq),
        "association alignment",
    )
    if len(x) < 2:
        reason = "insufficient_pairs"
    elif len(set(x)) == 1 or len(set(y)) == 1:
        reason = "constant_input"
    else:
        reason = None
    return {
        "n": len(x),
        "rho": None if reason else correlation(x, y, method="ranked"),
        "reason": reason,
    }


def trace(groups):
    """Summarize an already matched trajectory. Never pool its queries with other seeds."""
    rows = _series(groups)
    totals = {
        k: sum(g[k] for g in rows)
        for k in (
            "offered",
            "eligible",
            "nodes",
            "affected",
            *PARTITION,
            "lookup_support",
            "exposed",
            "affected_exposed",
            "current",
            "changed_reads",
            "potential_changes",
            "gains",
            "losses",
            "unchanged",
            "rank_changed",
            "score_changed",
            "score_only",
            "tied_changed",
        )
    }
    w = math.fsum(g["weight"] for g in rows)
    out = totals | {
        "groups": len(rows),
        "weight": w,
        "state": totals["affected"] / totals["nodes"],
        "reason": None if w else "zero_eligible_weight",
    }
    require(
        totals["incidence_only"] + totals["other"] == totals["affected"]
        and totals["overlap"] <= totals["other"],
        "inconsistent divergence partition",
    )
    for k in PARTITION:
        out[k + "_fraction"] = totals[k] / totals["nodes"]
    support = totals["lookup_support"]
    out["lookup_count"] = sum(g["lookup_count"] or 0 for g in rows) if support else None
    out["lookup_fraction"] = out["lookup_count"] / support if support else None
    for name in ("score_changed", "rank_changed"):
        out[name + "_fraction"] = (
            totals[name] / totals["eligible"] if totals["eligible"] else None
        )
    out["fields"] = {
        field: {
            "changed": sum(g["components"].get(field, 0) for g in rows),
            "applicable": sum(g["applicable"].get(field, 0) for g in rows),
        }
        for field in sorted(set().union(*(g["components"] for g in rows)))
    }
    for var in (
        "delta",
        "absolute",
        "order",
        "backlog",
        "absence",
        "hindsight",
        "gain",
        "loss",
        *ARMS,
        *HEURISTICS,
    ):
        out[var + "_sum"] = math.fsum(g[var + "_sum"] for g in rows)
        out[var] = out[var + "_sum"] / w if w else None
    out["cancellation"] = bool(out["gains"] and out["losses"])
    valid = [g for g in rows if g["weight"]]
    mean_abs = [g["absolute_sum"] / g["weight"] for g in valid]
    out["association"] = association(
        [g["affected"] / g["nodes"] for g in valid], mean_abs
    )
    out["read_association"] = association(
        [g["changed_reads"] for g in valid],
        [g["rank_changed"] / g["eligible"] for g in valid],
    )
    out["associated_components"] = {
        name: association([g["components"][name] / g["nodes"] for g in valid], mean_abs)
        for name in sorted(set.intersection(*(set(g["components"]) for g in rows)))
    }
    return out


def runs(groups, ticks_per_second, *, decompose=False):
    """Track only adjacent observations. A missing lookup cannot establish agreement."""
    require(type(ticks_per_second) is int and ticks_per_second > 0, "time scale")
    groups = list(groups)
    observed = [g for g in groups if g is not None]
    if not observed:
        return []
    _series(observed, continuous=True)
    records, active = [], {}
    supports = []
    for index, g in enumerate([*groups, None]):
        supports.append(set(g["lookup_owners"]) if g else set())
        present = set()
        if g is not None:
            present.update(("union", owner) for owner in g["changed"])
            if decompose:
                parts = divergence_sets(g["changed"])
                for key in PARTITION:
                    present.update((key, owner) for owner in parts[key])
                present.update(("lookup", owner) for owner in g["lookup_changed"])
        for measure, owner in sorted(active.keys() - present):
            start = active.pop((measure, owner))
            first, last = groups[start], groups[index - 1]
            left = groups[start - 1] if start else None
            right = g
            if measure == "lookup":
                if owner not in supports[start - 1]:
                    left = None
                if owner not in supports[index]:
                    right = None
            row = {
                "measure": measure,
                "owner": int(owner),
                "first": first["group"],
                "last": last["group"],
                "decisions": index - start,
                "seconds": (last["tick"] - first["tick"]) / ticks_per_second,
                "events": last["historical"] - first["historical"],
                "left_censored": start == 0,
                "right_censored": index == len(groups),
                "missing_before": bool(start and left is None),
                "missing_after": bool(index < len(groups) and right is None),
                "onset": (left["tick"], first["tick"]) if left else None,
                "return_interval": (last["tick"], right["tick"]) if right else None,
            }
            for field, key in (("reads", "read_counts"), ("writes", "write_counts")):
                row[field] = last[key].get(owner, 0) - first[key].get(owner, 0)
                require(row[field] >= 0, "operation counter reversal")
            records.append(row)
        for key in present:
            active.setdefault(key, index)
    return records


def stratify(groups, pre=None):
    """Descriptive partitions with no fitted test cutoffs. Keep unobserved levels."""
    rows = _series(groups)
    pending = {}
    if pre is not None:
        for g, before in zip(rows, pre, strict=True):
            validate(before)
            require(
                before["phase"] == "pre"
                and before["group"] == g["group"]
                and before["layout_id"] == g["layout_id"],
                "pre-ingestion stratum",
            )
            pending[g["group"]] = before["queued"]
    bins = {
        name: {label: [] for label in labels}
        for name, labels in {
            "repeat": ["repeated", "novel"],
            "composition": ["repeated", "novel", "mixed"],
            "tied": [True, False],
            "absent": [True, False],
            "queued": [True, False],
            "changed_read": [True, False],
            "warm_source": [],
            "warm_destination": [],
            "multiplicity": [],
        }.items()
    }
    for g in rows:
        labels = {
            "repeated" if q["strata"]["repeat"] else "novel" for q in g["queries"]
        }
        for q in g["queries"]:
            s = q["strata"]
            levels = dict(
                repeat="repeated" if s["repeat"] else "novel",
                composition="mixed" if len(labels) > 1 else next(iter(labels)),
                absent=g["absent"] > 0,
                queued=pending.get(g["group"], g["queued"]) > 0,
                changed_read=q["changed_read"],
                **{
                    k: s[k]
                    for k in ("tied", "warm_source", "warm_destination", "multiplicity")
                },
            )
            for k, label in levels.items():
                bins[k].setdefault(label, []).append((g["group"], q))
    result = []
    for key, levels in bins.items():
        subset = []
        for label, items in levels.items():
            valid = [q for _, q in items if q["reason"] is None]
            num = math.fsum(q["weight"] * q["delta"] for q in valid)
            w = math.fsum(q["weight"] for q in valid)
            subset.append(
                {
                    "stratum": key,
                    "level": label,
                    "groups": len({i for i, _ in items}),
                    "offered": len(items),
                    "eligible": len(valid),
                    "weight": w,
                    "delta_sum": num,
                    "delta": num / w if w else None,
                    "reason": None if w else "zero_eligible_weight",
                }
            )
        require(
            all(
                math.isclose(
                    math.fsum(r[k] for r in subset),
                    math.fsum(g[k] for g in rows),
                    abs_tol=1e-14,
                )
                for k in ("offered", "eligible", "weight", "delta_sum")
            ),
            "stratum totals differ from trace",
        )
        result.extend(subset)
    return result
