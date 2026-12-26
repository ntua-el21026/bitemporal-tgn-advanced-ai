"""Crossed and finite-population estimates for AAI-A-1.0.

Implements M. A. Peppas's Part A v1.3 §9 for the course population. Each
ratio uses its own eligible denominator. Arms, checkpoints and paired
contrasts share draws. Selection probabilities apply only to next requests.
"""

from collections import defaultdict
from fractions import Fraction
from functools import lru_cache
from itertools import pairwise, product
from math import fsum
from random import Random
from statistics import variance

from .design import require
from .outcomes import validate

TRAINING = tuple(range(27611, 27616))
ARRIVALS = tuple(range(7611, 7616))
GRID = tuple(product(TRAINING, ARRIVALS))
DRAWS = 2000
SEED = 27611


def _mean(values):
    values = tuple(values)
    if not values or None in values:
        return None
    return fsum(values) / len(values)


def _ratio(rows):
    y, x = zip(*rows, strict=True)
    total = fsum(x)
    return fsum(y) / total if total else None


def _partition(n):
    blocks = min(n, 8)
    width, extra = divmod(n, blocks)
    ends = [i * width + min(i, extra) for i in range(blocks + 1)]
    return [slice(left, right) for left, right in pairwise(ends)]


@lru_cache(maxsize=8)
def _draws(n_blocks):
    """Reuse the original MT19937 stream, including repeated arrival occurrences."""
    rng = Random(SEED)
    draws = []
    for _ in range(DRAWS):
        training = tuple(rng.randrange(5) for _ in TRAINING)
        arrivals = tuple(rng.randrange(5) for _ in ARRIVALS)
        blocks = tuple(
            tuple(rng.randrange(n_blocks) for _ in range(n_blocks)) for _ in arrivals
        )
        draws.append((training, arrivals, blocks))
    return draws


def _percentile(ordered, p):
    x = p * (len(ordered) - 1)
    i = int(x)
    return ordered[i] + (x - i) * (ordered[i + 1] - ordered[i])


def _interval(draws):
    values = sorted(v for v in draws if v is not None)
    valid = len(values) == DRAWS
    return {
        "attempted": len(draws),
        "defined": len(values),
        "undefined": len(draws) - len(values),
        "interval": [_percentile(values, p) for p in (0.025, 0.975)] if valid else None,
        "reason": None if valid else "undefined_draw",
    }


def _seed_checks(points):
    """Fixed responses. No request is removed from execution."""
    draws = _draws(1)
    sample = [
        _mean(points[i * 5 + j] for i in train for j in arrival)
        for train, arrival, _ in draws
    ]
    return {
        "seed_only": _interval(sample),
        "omit_training": {
            str(i): _mean(v for k, v in zip(GRID, points, strict=True) if k[0] != i)
            for i in TRAINING
        },
        "omit_arrival": {
            str(j): _mean(v for k, v in zip(GRID, points, strict=True) if k[1] != j)
            for j in ARRIVALS
        },
    }


def _bootstrap(matrix, groups, dense):
    """One block draw per sampled arrival occurrence across all its checkpoints."""
    points = [_ratio(rows) for rows in matrix]
    result = _seed_checks(points)
    result["point"] = _mean(points)
    result["omit_group"] = {
        str(group): _mean(_ratio(rows[:j] + rows[j + 1 :]) for rows in matrix)
        if len(groups) > 1
        else None
        for j, group in enumerate(groups)
    }
    if dense:
        # Seed sensitivity conditional on the single realized dense calendar.
        return result | {
            "interval": None,
            "attempted": 0,
            "defined": 0,
            "undefined": 0,
            "synchronized": None,
            "reason": "fixed_dense_calendar",
        }
    sections = _partition(len(groups))
    blocks = [
        [(fsum(v[0] for v in rows[s]), fsum(v[1] for v in rows[s])) for s in sections]
        for rows in matrix
    ]
    ordinary, synchronized = [], []
    for train, arrival, draw in _draws(len(sections)):
        for destination, sync in ((ordinary, False), (synchronized, True)):
            values = []
            for occurrence, j in enumerate(arrival):
                chosen = draw[0 if sync else occurrence]
                for i in train:
                    row = blocks[5 * i + j]
                    values.append(_ratio([row[b] for b in chosen]))
            destination.append(_mean(values))
    return result | _interval(ordinary) | {"synchronized": _interval(synchronized)}


def _operands(g, endpoint):
    if endpoint == "state":
        return g["affected"], g["nodes"]
    require(endpoint == "delta", "unknown outcome")
    return g["delta_sum"], g["weight"]


def _prepare(cells, endpoint, *, against=None, expected=None, isolated=False):
    """Enforce the comparison key before reducing, including all 25 planned positions."""
    require(
        not (set(cells) - set(GRID)) and not (set(against or {}) - set(GRID)),
        "foreign seed",
    )
    support = {}
    schedules = set()
    signatures = set()
    by_seed = {}
    for key in GRID:
        values = {}
        for arm, collection in enumerate(
            [cells] if against is None else [cells, against]
        ):
            series = list(collection.get(key, ()))
            require(
                all(a["group"] < b["group"] for a, b in pairwise(series)), "group order"
            )
            for g in series:
                validate(g)
                require(
                    g["phase"] == "post"
                    and (g["training_seed"], g["arrival_seed"]) == key,
                    "seed or phase mismatch",
                )
                idx = g["group"]
                if expected is not None:
                    require(
                        idx in expected and g["offered"] == expected[idx],
                        "off-calendar group",
                    )
                if isolated:
                    require(
                        g["schedule"] in ("original", "isolated"),
                        "only isolated sampling supports inclusion weights",
                    )
                schedules.add(g["schedule"])
                regime = g["regime"]
                if against is not None:
                    family, level = regime.split("/")
                    require(
                        endpoint == "state"
                        and family == ("independent" if arm else "node-correlated"),
                        "mechanism direction",
                    )
                    regime = level
                signatures.add((g["dataset"], g["model"], regime, g["nodes"]))
                identity = (g["tick"], g["layout_id"], g["offered"], g["weight"])
                require(
                    support.setdefault(idx, identity) == identity,
                    "unmatched layout or denominator",
                )
                y, x = _operands(g, endpoint)
                if arm:
                    if idx in values:
                        values[idx] = (values[idx][0] - y, x)
                else:
                    values[idx] = (y, x)
            if arm:
                present = {g["group"] for g in series}
                values = {i: v for i, v in values.items() if i in present}
        by_seed[key] = values
    require(
        len(signatures) <= 1
        and (isolated or len(schedules) <= 1 and "isolated" not in schedules),
        "mixed cells",
    )
    nodes = next(iter(signatures))[-1] if signatures else None
    return by_seed, support, nodes


def _empty():
    return {
        "grid": [],
        "point": None,
        "interval": None,
        "attempted": 0,
        "defined": 0,
        "undefined": 0,
        "reason": "incomplete_grid",
        "seed_only": None,
        "synchronized": None,
        "omit_group": {},
        "omit_training": {},
        "omit_arrival": {},
        "variance": None,
        "bounds": None,
    }


def _missing(y, mass, total, endpoint):
    """Only bound omitted terms when their eligible mass is independently identified."""
    if mass is None or not total:
        return None
    lower = 0 if endpoint == "state" else -mass
    return [(y + lower) / total, (y + mass) / total]


def _aggregate_bounds(grid):
    if any(g["bounds"] is None for g in grid):
        return None
    return [_mean(g["bounds"][i] for g in grid) for i in (0, 1)]


def crossed(cells, endpoint="state", *, against=None, expected=None):
    """One model, stream, schedule and regime. For RQ2 supply the independent comparison."""
    series, support, nodes = _prepare(
        cells, endpoint, against=against, expected=expected
    )
    groups = sorted(expected if expected is not None else support)
    out = _empty()
    matrix = []
    for key, rows in series.items():
        missing = [g for g in groups if g not in rows]
        ordered = [rows[g] for g in groups if g in rows]
        y, x = (fsum(v[i] for v in ordered) for i in (0, 1))
        value = y / x if not missing and x else None
        reason = (
            "missing"
            if not rows
            else "incomplete"
            if missing
            else "zero_weight"
            if not x
            else None
        )
        if reason is None:
            matrix.append(ordered)
        known = None
        if endpoint == "state" and nodes is not None:
            known = len(missing) * nodes
        elif all(g in support for g in missing):
            known = fsum(support[g][3] for g in missing)
        bounds = _missing(
            y,
            known,
            x + known if known is not None else None,
            "delta" if against is not None else endpoint,
        )
        out["grid"].append(
            {
                "training_seed": key[0],
                "arrival_seed": key[1],
                "numerator": y,
                "denominator": x,
                "missing": missing,
                "reason": reason,
                "value": value,
                "bounds": bounds,
            }
        )
    if len(matrix) == len(GRID):
        sample = next(iter(cells.values()))[0]
        out.update(_bootstrap(matrix, groups, sample["schedule"] == "dense"))
    else:
        out["bounds"] = _aggregate_bounds(out["grid"])
    return out


def _survey(records, design, residual, known=None):
    """One domain. Records give per-position (Y,X) with zeros outside the domain."""
    weights = {g: 1 / Fraction(pi) for g, (_, pi) in design.items()}
    ratios, totals = [], []
    for rows in records:
        y = fsum(rows[g][0] * weights[g] for g in design)
        x = (
            known
            if known is not None
            else fsum(rows[g][1] * weights[g] for g in design)
        )
        totals.append((y, x))
        ratios.append(y / x if x else None)
    point = _mean(ratios)
    if point is None:
        return ratios, totals, None
    by_stratum = defaultdict(list)
    for g, (h, _) in design.items():
        if h is None:
            continue
        terms = []
        for rows, ratio, (_, denom) in zip(records, ratios, totals, strict=True):
            y, x = rows[g]
            terms.append((y if known is not None else y - ratio * x) / denom)
        by_stratum[h].append(_mean(terms))
    contributions = []
    for h, size in enumerate(residual):
        z = by_stratum[h]
        n = len(z)
        require(1 < n <= size, "invalid sample size")
        contributions.append(size**2 * (1 - n / size) * variance(z) / n)
    return ratios, totals, fsum(contributions)


def _directed_mass(study):
    """Establish CollegeMsg query mass without forecasts or sampled outcomes.

    Each group has at least one event. Of the 8,976 events, 423 belong
    to the 293 registered groups, leaving 8,553 in 8,539 other groups.
    Even concentrating all 14 spare events in one group cannot exhaust
    100 distinct negatives drawn from 1,899 destinations (DATA §2).
    The same argument checks each registered group directly.
    """
    ext = study.spec["diagnosis"]["extension"]
    if study.spec.get("id") != "AAI-A-1.0" or ext["dataset"] != "collegemsg":
        return None
    source = study.spec["streams"]["collegemsg"]
    counts = [r["queries"] for r in study.extension]
    full, first = source["test"], source["through_event"]
    others = source["test_groups"] - len(counts)
    spare = full - sum(counts) - others
    require(
        source["test_groups"] == ext["frame_groups"]
        and min(counts) >= 1
        and others > 0
        and spare >= 0
        and 0 < first < full,
        "inconsistent isolated frame",
    )
    if max(max(counts), spare + 1) > 100:
        return None
    return {"full": full, "original": first, "tail": full - first}


def isolated(cells, study, endpoint="state", *, known_denominator=None):
    """All three domains. Only certainty and sample positions carry survey weights."""
    ext = study.spec["diagnosis"]["extension"]
    primary = {
        r["group_index"] for r in study.primary if r["dataset"] == ext["dataset"]
    }
    expected = {r["group_index"]: r["queries"] for r in study.extension}
    series, support, nodes = _prepare(cells, endpoint, expected=expected, isolated=True)
    for rows in cells.values():
        for g in rows:
            require(
                g["schedule"] == ("original" if g["group"] in primary else "isolated")
                and (g["dataset"], g["model"]) == (ext["dataset"], ext["model"]),
                "wrong isolated parent",
            )
    design = {
        r["group_index"]: (
            r["stratum"] if r["role"] == "sample" else None,
            Fraction(r["inclusion_probability"]),
        )
        for r in study.extension
        if r["role"] != "window_only"
    }
    directed = _directed_mass(study) if endpoint == "delta" else None
    if directed is not None:
        require(
            all(identity[3] == expected[g] for g, identity in support.items())
            and (known_denominator is None or known_denominator == directed),
            "directed query mass disagrees with certified frame",
        )
        known_denominator = directed
    residual = ext["residual_per_stratum"]
    for h, n in enumerate(residual):
        draws = [pi for stratum, pi in design.values() if stratum == h]
        require(
            len(draws) == ext["draw_per_stratum"]
            and set(draws) == {Fraction(len(draws), n)},
            "sampling support",
        )
    stop = max(primary) + 1
    frame = ext["frame_groups"]
    estimates = {}
    for domain, lo, hi in (
        ("full", 0, frame),
        ("original", 0, stop),
        ("tail", stop, frame),
    ):
        known = (known_denominator or {}).get(domain)
        if endpoint == "state" and nodes is not None:
            known = nodes * (hi - lo)
        out = _empty()
        out["population_denominator"] = known
        records = []
        for key, rows in series.items():
            missing = [g for g in design if lo <= g < hi and g not in rows]
            observed = {
                g: rows.get(g, (0, 0)) if lo <= g < hi else (0, 0) for g in design
            }
            records.append(observed)
            y = fsum(observed[g][0] / pi for g, (_, pi) in design.items())
            x = fsum(observed[g][1] / pi for g, (_, pi) in design.items())
            mass = None
            if nodes is not None and endpoint == "state":
                mass = fsum(nodes / design[g][1] for g in missing)
            elif directed is not None:
                mass = fsum(expected[g] / design[g][1] for g in missing)
            elif all(g in support for g in missing):
                mass = fsum(support[g][3] / design[g][1] for g in missing)
            denominator = (
                known if known is not None else (x + mass if mass is not None else None)
            )
            reason = (
                "missing"
                if not rows
                else "incomplete"
                if missing
                else "zero_weight"
                if not denominator
                else None
            )
            out["grid"].append(
                {
                    "training_seed": key[0],
                    "arrival_seed": key[1],
                    "missing": missing,
                    "reason": reason,
                    "numerator": y,
                    "denominator": denominator,
                    "value": None if reason else y / denominator,
                    "bounds": _missing(y, mass, denominator, endpoint),
                }
            )
        if all(r["reason"] is None for r in out["grid"]):
            ratios, totals, var = _survey(records, design, residual, known)
            for record, (y, x), ratio in zip(out["grid"], totals, ratios, strict=True):
                record.update(numerator=y, denominator=x, value=ratio)
            out.update(
                point=_mean(ratios), variance=var, reason=None, **_seed_checks(ratios)
            )
        else:
            out["bounds"] = _aggregate_bounds(out["grid"])
        estimates[domain] = out
    return estimates


def grids(study, series):
    """Read verified post-score summaries keyed by plan.Unit. Exclude controls and auxiliaries."""
    if not series:
        return
    spec = study.spec
    policy = spec["analysis"]
    require(
        policy["bootstrap_draws"] == DRAWS
        and policy["bootstrap_seed"] == SEED
        and tuple(spec["cohort"]["training_seeds"]) == TRAINING
        and tuple(spec["diagnosis"]["arrival_seeds"]) == ARRIVALS
        and policy["percentiles"] == [2.5, 97.5],
        "unregistered uncertainty policy",
    )
    ext = spec["diagnosis"]["extension"]
    registry = defaultdict(dict)
    for unit, groups in series.items():
        if (
            unit.family not in ("original", "isolated", "dense")
            or unit.regime not in spec["diagnosis"]["regimes"]
        ):
            continue
        key = unit.training_seed, unit.arrival_seed
        cell = registry[unit.dataset, unit.model, unit.regime, unit.schedule]
        require(
            key not in cell
            and all(
                (g["dataset"], g["model"], g["regime"], g["schedule"])
                == (unit.dataset, unit.model, unit.regime, unit.schedule)
                for g in groups
            ),
            "misfiled diagnostic group",
        )
        cell[key] = groups
    for ds, model in sorted({(d, m) for d, m, _ in study.roster("diagnosis")}):
        original = {
            r["group_index"]: r["queries"] for r in study.primary if r["dataset"] == ds
        }
        identity = {"dataset": ds, "model": model, "domain": None}
        for regime in spec["diagnosis"]["regimes"]:
            data = registry[ds, model, regime, "original"]
            header = identity | {"regime": regime, "schedule": "original"}
            for endpoint in ("state", "delta"):
                yield (
                    header
                    | {"endpoint": endpoint}
                    | crossed(data, endpoint, expected=original)
                )
            if regime.startswith("node-correlated/"):
                lower = regime.replace("node-correlated", "independent")
                contrast = regime.replace(
                    "node-correlated", "node-correlated-minus-independent"
                )
                yield (
                    header
                    | {"endpoint": "paired_state", "regime": contrast}
                    | crossed(
                        data,
                        against=registry[ds, model, lower, "original"],
                        expected=original,
                    )
                )
            if (ds, model) != (ext["dataset"], ext["model"]):
                continue
            children = registry[ds, model, regime, "isolated"]
            combined = {
                k: sorted([*groups, *children.get(k, ())], key=lambda g: g["group"])
                for k, groups in data.items()
                if groups
            }
            dense = registry[ds, model, regime, "dense"]
            union = {r["group_index"]: r["queries"] for r in study.extension}
            for endpoint in ("state", "delta"):
                label = header | {"endpoint": endpoint}
                yield (
                    label
                    | {"schedule": "dense"}
                    | crossed(dense, endpoint, expected=union)
                )
                for domain, estimate in isolated(combined, study, endpoint).items():
                    yield label | {"schedule": "isolated", "domain": domain} | estimate
