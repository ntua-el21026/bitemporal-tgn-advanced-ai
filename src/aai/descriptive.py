"""Aggregate display tables derived exclusively from validated N03 observations.

Group positions are the public schedule indices. No query identities, raw
time stamps, individual scores, or node identities enter these tables.
"""

from bisect import bisect_left
from collections import Counter
from math import fsum

from .design import require
from .outcomes import ARMS, HEURISTICS, PARTITION, runs, stratify, trace, validate


def _duration_table(post, scale):
    counts = Counter()
    for r in runs(post, scale, decompose=True):
        counts[
            r["measure"],
            r["first"],
            r["last"],
            r["decisions"],
            r["seconds"],
            r["events"],
            r["reads"],
            r["writes"],
            r["left_censored"],
            r["right_censored"],
            r["missing_before"],
            r["missing_after"],
            (r["onset"][1] - r["onset"][0]) / scale if r["onset"] else None,
            (r["return_interval"][1] - r["return_interval"][0]) / scale
            if r["return_interval"]
            else None,
        ] += 1
    keys = (
        "measure",
        "first",
        "last",
        "decisions",
        "seconds",
        "events",
        "reads",
        "writes",
        "left_censored",
        "right_censored",
        "missing_before",
        "missing_after",
        "onset_interval_seconds",
        "return_interval_seconds",
    )
    return [
        dict(zip(keys, key, strict=True)) | {"owners": n} for key, n in counts.items()
    ]


def _group(pre, post, gap):
    validate(pre)
    validate(post)
    require(
        pre["phase"] == "pre"
        and post["phase"] == "post"
        and all(
            pre[k] == post[k]
            for k in (
                "group",
                "tick",
                "nodes",
                "layout_id",
                "weight",
                "offered",
                "eligible",
                "dataset",
                "model",
                "regime",
                "training_seed",
                "arrival_seed",
                "schedule",
                "available",
                "historical",
            )
        ),
        "incompatible phase operands",
    )
    row = {
        k: post[k]
        for k in (
            "group",
            "affected",
            *PARTITION,
            "lookup_count",
            "lookup_support",
            "nodes",
            "exposed",
            "affected_exposed",
            "changed_reads",
            "potential_changes",
            "current",
            "offered",
            "eligible",
            "weight",
            "delta_sum",
            "gains",
            "losses",
            "unchanged",
            "rank_changed",
            "score_only",
            "score_changed",
            "tied_changed",
            "historical",
            "available",
            "absent",
        )
    }
    for k in ("historical_queries", "historical_terminal"):
        if k in post:
            row[k] = post[k]
    valid = [q for q in post["queries"] if q["reason"] is None]
    w = post["weight"]
    repeat = {q["strata"]["repeat"] for q in post["queries"]}
    row.update(
        composition="mixed"
        if len(repeat) > 1
        else "repeated"
        if True in repeat
        else "novel",
        gap_seconds=gap,
        state=post["affected"] / post["nodes"],
        ownerless=len(post["ownerless"]),
        pre_queued=pre["queued"],
        excluded=post["offered"] - post["eligible"],
        reason=None if w else "zero_eligible_weight",
    )
    for prefix, g in (("pre_", pre), ("", post)):
        for name in (
            "order",
            "backlog",
            "absence",
            "hindsight",
            "delta",
            "absolute",
            "gain",
            "loss",
            *ARMS,
            *HEURISTICS,
        ):
            row[prefix + name] = g[name + "_sum"] / w if w else None
    for method in HEURISTICS:
        row[method + "_minus_CA"] = (
            fsum(
                q["weight"] * (q["outcomes"][method]["rr"] - q["outcomes"]["CA"]["rr"])
                for q in valid
            )
            / w
            if w
            else None
        )
    for prefix, arm in (("", "D"), ("ca_", "CA")):
        for name in ("tie_mass", "margin", "distinct", "top1", "top10"):
            row[prefix + name] = (
                fsum(q["weight"] * q["outcomes"][arm][name] for q in valid) / w
                if w
                else None
            )
        row[prefix + "ties"] = sum(len(q["outcomes"][arm]["tied"]) for q in valid)
    for k in ("top1", "top10"):
        row[k + "_delta"] = (
            fsum(q["weight"] * q[k]["delta"] for q in valid) / w if w else None
        )
        for direction in ("entry", "exit"):
            row[k + "_" + direction] = sum(q[k][direction] for q in valid)
    row["changed_read_queries"] = sum(q["changed_read"] for q in valid)
    row["rank_after_read"] = sum(q["changed_read"] and q["rank_changed"] for q in valid)
    row["score_after_read"] = sum(
        q["changed_read"] and q["score_changed"] for q in valid
    )
    row["score_max_abs"] = max((q["score_max_abs"] for q in valid), default=None)
    return row


def describe(series, scale, parent=None, *, partial=False):
    """For isolated requests, optional parent supplies the actual preceding decisions."""
    require(
        type(scale) is int and scale > 0 and series.post,
        "empty trajectory or invalid tick scale",
    )
    isolated = series.post[0]["schedule"] == "isolated"
    anchors = []
    if parent is not None:
        require(
            isolated and parent.namespace == series.namespace,
            "unexpected schedule parent",
        )
        for p in parent.post:
            validate(p)
            require(
                p["phase"] == "post"
                and p["schedule"] == "original"
                and all(
                    p[k] == series.post[0][k]
                    for k in (
                        "model",
                        "dataset",
                        "training_seed",
                        "arrival_seed",
                        "regime",
                    )
                ),
                "isolated parent mismatch",
            )
            anchors.append(p["tick"])
        require(anchors == sorted(set(anchors)), "duplicate or disordered parent")
    result = {
        "trace": {} if isolated or partial else trace(series.post),
        "strata": [] if partial else stratify(series.post, series.pre),
        "runs": []
        if isolated
        else _duration_table([*series.post, None] if partial else series.post, scale),
        "groups": [],
        "components": [],
        "intersections": [],
        "patterns": [],
        "ownerless": [],
    }
    previous = None
    for pre, post in zip(series.pre, series.post, strict=True):
        tick = post["tick"]
        if isolated:
            before = bisect_left(anchors, tick)
            previous = anchors[before - 1] if before else None
        gap = (tick - previous) / scale if previous is not None else None
        result["groups"].append(_group(pre, post, gap))
        previous = tick
        for table in ("components", "intersections", "patterns", "ownerless"):
            fields = (
                post[table] if table != "ownerless" else dict.fromkeys(post[table], 1)
            )
            for name, count in sorted(fields.items()):
                row = {
                    "group": post["group"],
                    "field": name,
                    "count": count,
                    "nodes": post["nodes"],
                }
                if table == "components":
                    row["applicable"] = post["applicable"][name]
                    row.update(post["errors"].get(name, {}))
                result[table].append(row)
    if not isolated and not partial:
        summary = result["trace"]
        for method in HEURISTICS:
            key = method + "_minus_CA"
            summary[key] = (
                fsum(g["weight"] * g[key] for g in result["groups"] if g["weight"])
                / summary["weight"]
                if summary["weight"]
                else None
            )
    return result
