"""Reconcile released N03 means, counts and contrasts using their public operands.

Raw layouts, scores and paths remain private. Equality of the available
identities is necessary, but cannot independently verify the private inputs.
"""

from collections import Counter, defaultdict
from math import fsum, isclose, isfinite

from .design import require
from .outcomes import ARMS, HEURISTICS, PARTITION, association

MEANS = (
    "order",
    "backlog",
    "absence",
    "hindsight",
    "delta",
    "gain",
    "loss",
    "absolute",
    *ARMS,
    *HEURISTICS,
)
TOP = ("top1", "top10")


def _close(x, y):
    # Printed means can have been rounded after summing per-query differences.
    return isclose(x, y, abs_tol=2e-15, rel_tol=0)


def _number(x):
    return type(x) in (float, int) and isfinite(x)


def _count(x, limit):
    return type(x) is int and 0 <= x <= limit


def _means(g, prefix):
    v = {k: g[prefix + k] for k in MEANS}
    require(
        all(_number(x) and -1 <= x <= 1 for x in v.values())
        and all(v[k] > 0 for k in (*ARMS, *HEURISTICS))
        and v["loss"] <= 0 <= v["gain"]
        and _close(v["absolute"], v["gain"] - v["loss"])
        and _close(v["delta"], v["gain"] + v["loss"])
        and all(
            _close(v[k], v[a] - v[b])
            for k, a, b in (
                ("delta", "D", "CA"),
                ("order", "D", "CP"),
                ("backlog", "CP", "CA"),
                ("absence", "CA", "CH"),
                ("hindsight", "D", "CH"),
            )
        ),
        "inconsistent signed and absolute effects",
    )


def _ranking(g, n):
    width = None
    for prefix, arm in (("", "D"), ("ca_", "CA")):
        ties = g[prefix + "ties"]
        require(
            _number(g[prefix + "margin"])
            and _count(ties, 100 * n)
            and _number(g[prefix + "distinct"])
            and 1 <= g[prefix + "distinct"] <= 101
            and _number(g[prefix + "tie_mass"])
            and 1 / 101 - 2e-15 <= g[prefix + "tie_mass"] <= 1
            and g[arm] >= 1 / 101 - 2e-15
            and 0 <= g[prefix + "top1"] <= g[prefix + "top10"] <= 1,
            "invalid ranking operands",
        )
        if n == 1:
            # One eligible query identifies the number above the tied target.
            above = round(1 / g[arm] - 1 - ties / 2)
            candidates = round((ties + 1) / g[prefix + "tie_mass"])
            margin = g[prefix + "margin"]
            distinct = g[prefix + "distinct"]
            require(
                2 <= candidates <= 101
                and (width is None or candidates == width)
                and g[prefix + "tie_mass"] == (ties + 1) / candidates
                and int(distinct) == distinct
                and 1 + int(above > 0) + int(above + ties + 1 < candidates)
                <= distinct
                <= candidates - ties
                and (margin < 0 if above else margin == 0 if ties else margin > 0)
                and 0 <= above < candidates - ties
                and g[arm] == 1 / (1 + above + ties / 2)
                and all(
                    g[prefix + key] == max(0, min(1, (k - above) / (1 + ties)))
                    for k, key in zip((1, 10), TOP, strict=True)
                ),
                "single-query midrank or fractional inclusion",
            )
            width = candidates
    for k in TOP:
        actual, canonical = g[k], g["ca_" + k]
        entry, exit_ = g[k + "_entry"], g[k + "_exit"]
        require(
            _number(actual)
            and _number(canonical)
            and _number(g[k + "_delta"])
            and -1 <= g[k + "_delta"] <= 1
            and _close(g[k + "_delta"], actual - canonical)
            and _count(entry, n)
            and _count(exit_, n)
            and entry + exit_ <= g["score_changed"]
            and entry <= actual * n + 2e-15 * n
            and exit_ <= (1 - actual) * n + 2e-15 * n
            and exit_ <= canonical * n + 2e-15 * n
            and entry <= (1 - canonical) * n + 2e-15 * n
            and (
                n != 1
                or (entry, exit_)
                == (
                    int(actual == 1 and canonical == 0),
                    int(actual == 0 and canonical == 1),
                )
            ),
            "inconsistent top-k inclusion or crossing",
        )


def _group(g):
    n = g["eligible"]
    nodes = g["nodes"]
    require(
        type(nodes) is int
        and nodes > 0
        and all(
            _count(g[k], nodes)
            for k in (
                "affected",
                *PARTITION,
                "lookup_support",
                "exposed",
                "affected_exposed",
                "current",
                "changed_reads",
                "potential_changes",
            )
        )
        and g["incidence_only"] + g["other"] == g["affected"]
        and g["overlap"] <= g["other"]
        and g["state"] == g["affected"] / nodes
        and g["affected_exposed"] <= min(g["affected"], g["exposed"])
        and (
            _count(g["lookup_count"], g["lookup_support"])
            if g["lookup_support"]
            else g["lookup_count"] is None
        )
        and 0 <= g["pre_queued"] <= g["available"] <= g["historical"]
        and g["available"] + g["absent"] == g["historical"],
        "inconsistent owner or history support",
    )
    require(
        type(g["offered"]) is int
        and g["offered"] > 0
        and _count(n, g["offered"])
        and g["weight"] == n
        and g["excluded"] == g["offered"] - n
        and g["reason"] == (None if n else "zero_eligible_weight")
        and all(
            _count(g[k], n)
            for k in (
                "gains",
                "losses",
                "unchanged",
                "rank_changed",
                "score_only",
                "score_changed",
                "tied_changed",
                "changed_read_queries",
                "score_after_read",
                "rank_after_read",
            )
        )
        and g["gains"] + g["losses"] == g["rank_changed"] == n - g["unchanged"]
        and g["rank_changed"] + g["score_only"]
        == g["score_changed"]
        >= g["tied_changed"]
        and g["rank_after_read"] <= g["score_after_read"] <= g["changed_read_queries"]
        and g["score_after_read"] <= g["score_changed"]
        and g["rank_after_read"] <= g["rank_changed"]
        and g["score_after_read"] - g["rank_after_read"] <= g["score_only"]
        and g["score_changed"] - g["score_after_read"] <= n - g["changed_read_queries"],
        "inconsistent query counts",
    )
    if not n:
        keys = [p + k for p in ("", "pre_") for k in MEANS]
        keys += [
            p + k for p in ("", "ca_") for k in (*TOP, "margin", "distinct", "tie_mass")
        ]
        keys += [k + "_delta" for k in TOP] + [k + "_minus_CA" for k in HEURISTICS]
        require(
            all(g[k] is None for k in (*keys, "score_max_abs"))
            and g["delta_sum"] == g["ties"] == g["ca_ties"] == 0
            and all(g[k + "_" + d] == 0 for k in TOP for d in ("entry", "exit")),
            "defined response without support",
        )
        return
    _means(g, "")
    _means(g, "pre_")
    _ranking(g, n)
    require(
        g["delta"] == g["delta_sum"] / n
        and g["CP"] == g["CA"]
        and g["backlog"] == 0
        and g["order"] == g["delta"]
        and (g["gain"] > 0) == bool(g["gains"])
        and (g["loss"] < 0) == bool(g["losses"])
        and g["gain"] <= g["gains"] / n
        and -g["loss"] <= g["losses"] / n
        and all(_close(g[k + "_minus_CA"], g[k] - g["CA"]) for k in HEURISTICS)
        and _number(g["score_max_abs"])
        and g["score_max_abs"] >= 0
        and bool(g["score_max_abs"]) == bool(g["score_changed"]),
        "inconsistent response decomposition",
    )


def _trace(row, groups, t):
    for k in (
        "offered",
        "eligible",
        "weight",
        "gains",
        "losses",
        "unchanged",
        "score_only",
        "rank_changed",
        "tied_changed",
        "score_changed",
        "current",
        "exposed",
        "affected_exposed",
        "changed_reads",
        "potential_changes",
        "affected",
        "nodes",
        *PARTITION,
        "lookup_support",
    ):
        require(t[k] == sum(g[k] for g in groups), "trace total for " + k)
    n = t["weight"]
    require(
        t["groups"] == len(groups)
        and t["state"] == t["affected"] / t["nodes"]
        and all(t[k + "_fraction"] == t[k] / t["nodes"] for k in PARTITION)
        and all(
            t[k + "_fraction"] == (t[k] / n if n else None)
            for k in ("rank_changed", "score_changed")
        )
        and t["lookup_count"]
        == (
            sum(g["lookup_count"] or 0 for g in groups) if t["lookup_support"] else None
        )
        and t["lookup_fraction"]
        == (t["lookup_count"] / t["lookup_support"] if t["lookup_support"] else None)
        and t["cancellation"] is bool(t["gains"] and t["losses"])
        and t["reason"] == (None if n else "zero_eligible_weight")
        and t["delta_sum"] == fsum(g["delta_sum"] for g in groups),
        "trace cancellation or denominator",
    )
    valid = [g for g in groups if g["weight"]]
    for k in MEANS:
        total = t[k + "_sum"]
        require(
            _number(total)
            and (t[k] == total / n if n else total == 0 and t[k] is None)
            and isclose(
                total,
                fsum(g[k] * g["weight"] for g in valid),
                abs_tol=2e-15 * n,
                rel_tol=0,
            ),
            "trace sum or mean for " + k,
        )
    for k in HEURISTICS:
        key = k + "_minus_CA"
        require(
            t[key] == (fsum(g[key] * g["weight"] for g in valid) / n if n else None),
            "heuristic comparison",
        )
    magnitude = [g["absolute"] for g in valid]
    require(
        t["association"] == association([g["state"] for g in valid], magnitude)
        and t["read_association"]
        == association(
            [g["changed_reads"] for g in valid],
            [g["rank_changed"] / g["eligible"] for g in valid],
        ),
        "trace associations",
    )
    components = defaultdict(dict)
    counts, support = Counter(), Counter()
    for c in row["components"]:
        f = c["field"]
        by_owner = components[c["group"]]
        require(
            f not in by_owner
            and _count(c["count"], c["applicable"])
            and 0 < c["applicable"] <= c["nodes"] == groups[0]["nodes"],
            "invalid component support",
        )
        by_owner[f] = c["count"] / c["nodes"]
        counts[f] += c["count"]
        support[f] += c["applicable"]
    require(
        components.keys() == {g["group"] for g in groups}
        and t["fields"]
        == {f: {"changed": v, "applicable": support[f]} for f, v in counts.items()}
        and t["associated_components"]
        == {
            k: association([components[g["group"]][k] for g in valid], magnitude)
            for k in set.intersection(*(set(v) for v in components.values()))
        },
        "component totals and associations",
    )


def _strata(row, groups):
    levels = defaultdict(dict)
    for r in row["strata"]:
        k, label = r["stratum"], r["level"]
        n = r["weight"]
        require(
            label not in levels[k]
            and _count(r["groups"], len(groups))
            and _count(r["eligible"], r["offered"])
            and n == r["eligible"]
            and abs(r["delta_sum"]) <= n
            and r["delta"] == (r["delta_sum"] / n if n else None)
            and r["reason"] == (None if n else "zero_eligible_weight"),
            "invalid stratum support or effect",
        )
        levels[k][label] = r
    require(
        set(levels)
        == {
            "repeat",
            "composition",
            "tied",
            "absent",
            "queued",
            "changed_read",
            "warm_source",
            "warm_destination",
            "multiplicity",
        },
        "incomplete strata",
    )
    require(
        set(levels["composition"]) == {"novel", "mixed", "repeated"}
        and set(levels["repeat"]) == {"novel", "repeated"}
        and all(
            set(levels[k]) == {True, False}
            for k in ("tied", "absent", "queued", "changed_read")
        )
        and levels["changed_read"][True]["eligible"]
        == sum(g["changed_read_queries"] for g in groups),
        "missing group or query levels",
    )
    for subset in levels.values():
        for k in ("offered", "eligible", "weight", "delta_sum"):
            require(
                isclose(
                    fsum(r[k] for r in subset.values()),
                    fsum(g[k] for g in groups),
                    abs_tol=1e-14,
                    rel_tol=0 if k != "delta_sum" else 1e-14,
                ),
                "stratum totals",
            )
    for key, label in (
        ("composition", lambda g: g["composition"]),
        ("tied", lambda g: g["offered"] > 1),
        ("absent", lambda g: g["absent"] > 0),
        ("queued", lambda g: g["pre_queued"] > 0),
    ):
        for value, r in levels[key].items():
            subset = [g for g in groups if label(g) == value]
            require(
                r["groups"] == len(subset)
                and all(
                    fsum(g[k] for g in subset) == r[k]
                    for k in ("offered", "eligible", "weight")
                )
                and isclose(
                    r["delta_sum"],
                    fsum(g["delta_sum"] for g in subset),
                    abs_tol=2e-15 * r["weight"],
                    rel_tol=0,
                ),
                "group stratum reconciliation",
            )


def _swap(row):
    """Check all public cuts without exporting physical event or owner IDs."""
    groups = row["extra"]
    if not groups:
        return
    require(
        len(groups) == 6
        and len({r["group"] for r in groups}) == 1
        and len({r["equal_time"] for r in groups}) == 1
        and Counter(r["shared"] for r in groups) == {True: 3, False: 3},
        "incomplete swap exposure",
    )
    for shared in (True, False):
        path = [r for r in groups if r["shared"] == shared]
        require(
            [r["checkpoint"] for r in path] == ["immediate", "after8", "decision"],
            "swap cuts",
        )
        for r in path:
            require(
                r["dataset"] == row["dataset"]
                and r["model"] == row["model"] == "M1"
                and r["retained_messages"] == r["selected_retained"] == 0
                and r["incidence_only"] + r["other"] == r["affected"] <= r["nodes"]
                and 0 <= r["overlap"] <= r["other"]
                and 0 <= r["rank_changed"] <= r["eligible"] <= r["offered"]
                and r["rank_changed"] <= r["score_changed"] <= r["offered"]
                and 0 <= r["removed"] <= r["ordered_changed"] <= r["nodes"]
                and r["removed"] <= r["removals"]
                and 0 <= r["reordered"] <= r["ordered_changed"],
                "inconsistent swap exposure",
            )
            for field in ("rank", "score"):
                cut = next(
                    (v["checkpoint"] for v in path if v[field + "_changed"]), None
                )
                require(
                    r["first_" + field] == cut, "inconsistent first prediction change"
                )
            for key in ("first", "first_global", "first_owner", "first_maintenance"):
                lag = r[key + ("_read_after" if key == "first" else "_after")]
                i = r[key + "_position"]
                owners = r[key + "_read_owners"]
                affected = r[key + "_affected_owners"]
                if r[key + "_read"]:
                    require(
                        type(i) is int
                        and i >= 1
                        and lag == max(0, i - 2)
                        and i <= r["message_inputs"] // 2
                        and _count(affected, r["nodes"])
                        and _count(owners, affected)
                        and (key != "first_global" or owners == 0)
                        and (key != "first_owner" or owners > 0),
                        "inconsistent first read",
                    )
                else:
                    require(
                        i is lag is owners is affected is None, "unobserved first read"
                    )


def _layout(row):
    groups = row["extra"]
    require(len(groups) == 4, "candidate endpoints")
    for a, b in (groups[:2], groups[2:]):
        require(
            (a["arm"], b["arm"]) == ("D", "CA")
            and all(
                a[k] == b[k]
                for k in ("group", "eligible", "offered", "sampled_size", "full_size")
            )
            and all(
                r["dataset"] == row["dataset"]
                and r["model"] == row["model"]
                and 0
                <= r["outside_band"]
                <= r["changed_scores"]
                <= r["common_positions"]
                == r["offered"] * r["sampled_size"]
                and r["layout_changed"] is bool(r["changed_scores"])
                and 0 <= r["changed_ranks"] <= r["eligible"] <= r["offered"]
                for r in (a, b)
            ),
            "catalog support",
        )
        for r in (a, b):
            for key, width in (
                ("sampled", "sampled_size"),
                ("restricted", "sampled_size"),
                ("full", "full_size"),
            ):
                rank = r[key + "_rank"]
                require(
                    (_number(rank) and 1 <= rank <= r[width])
                    if r["eligible"]
                    else rank is None,
                    "catalog rank support",
                )
        if a["eligible"]:
            require(
                all(
                    a[k] == b[k] and _number(a[k])
                    for k in (
                        "sampled_delta",
                        "full_delta",
                        "layout_effect",
                        "universe_effect",
                    )
                )
                and _close(
                    a["full_delta"] - a["sampled_delta"],
                    a["layout_effect"] + a["universe_effect"],
                ),
                "catalog effects",
            )
            if a["eligible"] == 1:

                def contrast(k, a=a, b=b):
                    return 1 / a[k + "_rank"] - 1 / b[k + "_rank"]

                require(
                    a["sampled_delta"] == contrast("sampled")
                    and a["full_delta"] == contrast("full")
                    and a["layout_effect"]
                    == contrast("restricted") - a["sampled_delta"],
                    "single-query catalog effects",
                )


def check_record(row, *, complete):
    if row.get("family") == "intervention":
        _swap(row)
        return
    if row.get("family") == "catalog":
        _layout(row)
        return
    groups = row["groups"]
    require(
        groups
        and bool(row["strata"]) == complete
        and (
            "family" not in row
            or bool(row["trace"]) == (complete and row["family"] != "isolated")
        )
        and len({g["group"] for g in groups}) == len(groups),
        "missing or duplicated group support",
    )
    for g in groups:
        _group(g)
    if row["trace"]:
        _trace(row, groups, row["trace"])
    if row["strata"]:
        _strata(row, groups)


def check_displays(tables, fragments):
    """Check observable identities without computing a statistical grid."""
    require(not tables.keys() & fragments.keys(), "overlapping evidence")
    for key, row in (tables | fragments).items():
        check_record(row, complete=key in tables)
