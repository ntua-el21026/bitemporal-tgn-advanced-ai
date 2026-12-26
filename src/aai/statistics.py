"""Crossed and finite-population estimates for AAI-A-1.0.

Implements M. A. Peppas's Part A v1.3 §9 for the course population. Each
ratio uses its own eligible denominator. Arms, checkpoints and paired
contrasts share draws. Selection probabilities apply only to next requests.
"""

from collections import Counter, defaultdict
from fractions import Fraction
from functools import lru_cache
from itertools import pairwise, product
from math import fsum, inf, nextafter
from random import Random
from statistics import variance

from .derivatives import check_record
from .design import require
from .lineage import digest
from .outcomes import PARTITION, validate

TRAINING = tuple(range(27611, 27616))
ARRIVALS = tuple(range(7611, 7616))
GRID = tuple(product(TRAINING, ARRIVALS))
DRAWS = 2000
SEED = 27611
STATE = ("state", *PARTITION)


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


def _seed_checks(points, resample=True):
    """Fixed responses. No request is removed from execution."""
    draws = _draws(1) if resample else ()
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


def _bootstrap(matrix, groups, dense, resample=True):
    """One block draw per sampled arrival occurrence across all its checkpoints."""
    points = [_ratio(rows) for rows in matrix]
    result = _seed_checks(points, resample)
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
    if not resample:
        return result | {"reason": None}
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


def _validated(cells):
    return {key: [validate(g) for g in groups] for key, groups in cells.items()}


def _operands(g, endpoint):
    if endpoint in PARTITION:
        return g[endpoint], g["nodes"]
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
                        endpoint in STATE
                        and family == ("independent" if arm else "node-correlated"),
                        "mechanism direction",
                    )
                    regime = level
                signatures.add((g["dataset"], g["model"], regime, g["nodes"]))
                identity = (
                    g.get("tick"),
                    g.get("layout_id"),
                    g["offered"],
                    g["weight"],
                )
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
    lower = 0 if endpoint in STATE else -mass
    return [(y + lower) / total, (y + mass) / total]


def _aggregate_bounds(grid):
    if any(g["bounds"] is None for g in grid):
        return None
    return [_mean(g["bounds"][i] for g in grid) for i in (0, 1)]


def crossed(
    cells, endpoint="state", *, against=None, expected=None, eligible_mass=None
):
    other = None if against is None else _validated(against)
    return _crossed(
        _validated(cells),
        endpoint,
        against=other,
        expected=expected,
        eligible_mass=eligible_mass,
    )


def control_issue(controls, member, schedule, group):
    """Both registered checks must clear the same calendar and predictor."""
    scope = controls[member][schedule]
    pair = scope[group] if schedule == "isolated" else scope
    require(set(pair) == {"no_delay", "tie_only"}, "control scope")
    if "failed" in pair.values():
        return "control_failed"
    if "pending" in pair.values():
        return "control_pending"
    require(set(pair.values()) == {"verified"}, "unknown control disposition")
    return None


def _hold(rows, blocked, key):
    """Exclude outcomes only after checking layout and mass on every observation."""
    for group in blocked.get(key, ()):
        rows.pop(group)


def _explain(out, missing, blocked, key):
    held = blocked.get(key, {})
    counts = Counter(held[i] for i in missing if i in held)
    if counts:
        reason = "control_failed" if counts["control_failed"] else "control_pending"
        out["grid"][-1].update(reason=reason, withheld=dict(counts))
        if out["reason"] != "control_failed":
            out["reason"] = reason


def _crossed(
    cells,
    endpoint="state",
    *,
    against=None,
    expected=None,
    eligible_mass=None,
    resample=True,
    catalog=None,
    blocked=None,
):
    """One model, stream, schedule and regime. For RQ2 supply the independent comparison."""
    series, support, nodes = _prepare(
        cells, endpoint, against=against, expected=expected
    )
    nodes = _node_count(nodes, catalog)
    groups = sorted(expected if expected is not None else support)
    out = _empty()
    if eligible_mass is not None:
        require(
            set(eligible_mass) == set(groups)
            and all(eligible_mass[i] == identity[3] for i, identity in support.items()),
            "observed mass contradicts the directed layout",
        )
    matrix = []
    for key, rows in series.items():
        if blocked:
            _hold(rows, blocked, key)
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
        if endpoint in STATE:
            if nodes is not None:
                known = len(missing) * nodes
        elif eligible_mass is not None:
            known = fsum(eligible_mass[g] for g in missing)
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
                "missing_mass": known,
                "missing": missing,
                "reason": reason,
                "value": value,
                "bounds": bounds,
            }
        )
        if blocked:
            _explain(out, missing, blocked, key)
    if len(matrix) == len(GRID):
        if endpoint in PARTITION:
            out.update(
                point=_mean(r["value"] for r in out["grid"]), reason="descriptive"
            )
        else:
            sample = cells[GRID[0]][0]
            out.update(
                _bootstrap(matrix, groups, sample["schedule"] == "dense", resample)
            )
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


def _primary_mass(study, ds, sources):
    """A directed target occupies one position and cannot mask a negative.

    Even if every other contact at the tick has the same source and a
    different destination in the sampled list, one competitor must remain.
    """
    if study.spec.get("id") != "AAI-A-1.0":
        return None
    (source,) = [r for r in sources if r["dataset"] == ds]
    rule = study.spec["evaluation"]
    require(
        source["direction"] == "directed"
        and rule["candidate_key"] == "development-query-v1"
        and rule["max_negatives"] == 100
        and int(source["test"]) == study.spec["streams"][ds]["test"],
        "uncertified primary source",
    )
    width = min(rule["max_negatives"], int(source["destinations"]) - 1)
    mass = {}
    for g in study.primary:
        if g["dataset"] == ds:
            require(
                0 < g["queries"] == g["contacts"] <= width
                and g["group_index"] not in mass,
                "cannot certify eligible mass",
            )
            mass[g["group_index"]] = g["queries"]
    require(
        sum(mass.values()) == study.spec["streams"][ds]["offered_queries"],
        "primary coverage",
    )
    return mass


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


def _node_count(observed, known):
    require(
        known is None or observed is None or known == observed,
        "wrong real-node catalog",
    )
    return known if known is not None else observed


def isolated(cells, study, endpoint="state", *, known_denominator=None):
    return _isolated(
        _validated(cells), study, endpoint, known_denominator=known_denominator
    )


def _isolated(
    cells,
    study,
    endpoint="state",
    *,
    known_denominator=None,
    resample=True,
    catalog=None,
    blocked=None,
):
    """All three domains. Only certainty and sample positions carry survey weights."""
    ext = study.spec["diagnosis"]["extension"]
    primary = {
        r["group_index"] for r in study.primary if r["dataset"] == ext["dataset"]
    }
    expected = {r["group_index"]: r["queries"] for r in study.extension}
    series, support, nodes = _prepare(cells, endpoint, expected=expected, isolated=True)
    nodes = _node_count(nodes, catalog)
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
    if blocked:
        for key, rows in series.items():
            _hold(rows, blocked, key)
    estimates = {}
    for domain, lo, hi in (
        ("full", 0, frame),
        ("original", 0, stop),
        ("tail", stop, frame),
    ):
        known = (known_denominator or {}).get(domain)
        if endpoint in STATE and nodes is not None:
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
            if nodes is not None and endpoint in STATE:
                mass = fsum(nodes / design[g][1] for g in missing)
            elif directed is not None:
                mass = fsum(expected[g] / design[g][1] for g in missing)
            elif endpoint == "delta" and all(g in support for g in missing):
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
                    "missing_mass": mass,
                    "value": None if reason else y / denominator,
                    "bounds": _missing(y, mass, denominator, endpoint),
                }
            )
            if blocked:
                _explain(out, missing, blocked, key)
        if all(r["reason"] is None for r in out["grid"]):
            ratios, totals, var = _survey(records, design, residual, known)
            for record, (y, x), ratio in zip(out["grid"], totals, ratios, strict=True):
                record.update(numerator=y, denominator=x, value=ratio)
            out.update(point=_mean(ratios), variance=var, reason=None)
            if endpoint in PARTITION:
                out["reason"] = "descriptive"
            else:
                out.update(_seed_checks(ratios, resample))
        else:
            out["bounds"] = _aggregate_bounds(out["grid"])
        estimates[domain] = out
    return estimates


def grids(study, series, sources=(), *, controls=None):
    checked = _validated(series)
    yield from _grids(study, checked, sources, resample=True, controls=controls)


def _grids(study, series, sources, *, resample, controls=None):
    """Read verified post-score summaries keyed by plan.Unit. Exclude controls and auxiliaries."""
    if not series and study.spec.get("id") != "AAI-A-1.0":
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
    catalogs = {}
    if spec.get("id") == "AAI-A-1.0":
        from .analysis import source_checks

        source_checks(study, sources, (), ())
        for row in sources:
            ds = row["dataset"]
            if ds not in spec["streams"]:
                continue
            # One person namespace in CollegeMsg. The other two maps
            # allocate separate source and destination roles.
            actors, targets = int(row["sources"]), int(row["destinations"])
            require(
                (row["src_role"] == row["dst_role"]) == (ds == "collegemsg"),
                "catalog role mismatch",
            )
            if ds == "collegemsg":
                require(actors == targets, "inconsistent shared roles")
            catalogs[ds] = targets if ds == "collegemsg" else actors + targets
    registry = defaultdict(dict)
    blocked = defaultdict(dict)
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
        if spec.get("id") == "AAI-A-1.0":
            require(controls is not None, "missing diagnostic controls")
        if controls is not None:
            holds = {
                g["group"]: reason
                for g in groups
                if (
                    reason := control_issue(
                        controls, unit.member, unit.schedule, g["group"]
                    )
                )
            }
            if holds:
                require(unit.schedule != "original", "unverified primary parent")
                blocked[unit.regime, unit.schedule][key] = holds
    for ds, model in sorted({(d, m) for d, m, _ in study.roster("diagnosis")}):
        original = {
            r["group_index"]: r["queries"] for r in study.primary if r["dataset"] == ds
        }
        mass = _primary_mass(study, ds, sources)
        policy_args = {"catalog": catalogs.get(ds), "resample": resample}
        identity = {"dataset": ds, "model": model, "domain": None}
        for regime in spec["diagnosis"]["regimes"]:
            data = registry[ds, model, regime, "original"]
            header = identity | {"regime": regime, "schedule": "original"}
            for endpoint in (*STATE, "delta"):
                yield (
                    header
                    | {"endpoint": endpoint}
                    | _crossed(
                        data,
                        endpoint,
                        expected=original,
                        eligible_mass=mass,
                        **policy_args,
                    )
                )
            if regime.startswith("node-correlated/"):
                lower = regime.replace("node-correlated", "independent")
                contrast = regime.replace(
                    "node-correlated", "node-correlated-minus-independent"
                )
                for endpoint in STATE:
                    yield (
                        header
                        | {"endpoint": "paired_" + endpoint, "regime": contrast}
                        | _crossed(
                            data,
                            endpoint,
                            against=registry[ds, model, lower, "original"],
                            expected=original,
                            eligible_mass=mass,
                            **policy_args,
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
            for endpoint in (*STATE, "delta"):
                label = header | {"endpoint": endpoint}
                yield (
                    label
                    | {"schedule": "dense"}
                    | _crossed(
                        dense,
                        endpoint,
                        expected=union,
                        eligible_mass=union if mass else None,
                        blocked=blocked[regime, "dense"],
                        **policy_args,
                    )
                )
                for domain, estimate in _isolated(
                    combined,
                    study,
                    endpoint,
                    blocked=blocked[regime, "isolated"],
                    **policy_args,
                ).items():
                    yield label | {"schedule": "isolated", "domain": domain} | estimate


def _released(unit, row, catalogs, *, complete=True):
    """Reconstruct only aggregate operands. Private tick and layout checks precede release."""
    require(
        row.get("family", unit.family) == unit.family, "different diagnostic family"
    )
    check_record(row, complete=complete)
    groups = row["groups"]
    for g in groups:
        n = g["nodes"]
        require(
            catalogs.setdefault(unit.dataset, n) == n
            and g["weight"] == g["eligible"] == g["offered"] > 0
            and g["excluded"] == 0
            and g["reason"] is None,
            "directed query or owner denominators",
        )
    return [
        dict(
            (
                (k, g[k])
                for k in (
                    "group",
                    "affected",
                    "nodes",
                    *PARTITION,
                    "offered",
                    "weight",
                    "delta_sum",
                )
            ),
            dataset=unit.dataset,
            model=unit.model,
            regime=unit.regime,
            schedule=unit.schedule,
            training_seed=unit.training_seed,
            arrival_seed=unit.arrival_seed,
            phase="post",
        )
        for g in groups
    ]


def _check_interval(sample, lo, hi):
    # Every certified position has strictly positive mass. Every draw is defined.
    require(
        sample["attempted"] == sample["defined"] == DRAWS
        and sample["undefined"] == 0
        and sample["reason"] is None
        and type(sample["interval"]) is list
        and len(sample["interval"]) == 2
        and lo <= sample["interval"][0] <= sample["interval"][1] <= hi,
        "contradictory interval support",
    )


def reconcile(study, units, tables, fragments, rows, sources, *, controls=None):
    """Check all coordinates, paired ratios, bounds and support without resampling."""
    require(not tables.keys() & fragments.keys(), "overlapping evidence")
    records, catalogs = {}, {}
    for key, t in (tables | fragments).items():
        u = units[key]
        if (
            u.family in ("original", "isolated", "dense")
            and u.regime in study.spec["diagnosis"]["regimes"]
        ):
            require(
                bool(t["trace"]) == (u.family != "isolated" and key in tables),
                "trace support disagrees with observation status",
            )
            records[u] = _released(u, t, catalogs, complete=key in tables)
        else:
            check_record(t, complete=key in tables)
    expected = _grids(study, records, sources, resample=False, controls=controls)
    for actual, ref in zip(rows, expected, strict=True):
        checked = actual.copy()
        if ref["seed_only"] is not None:
            lo = 0 if ref["endpoint"] == "state" else -1
            # A normalized survey total may exceed unity when estimated query
            # mass differs from the known frame mass. Seed draws remain convex.
            values = [g["value"] for g in ref["grid"]]
            _check_interval(
                checked.pop("seed_only"),
                nextafter(min(values), -inf),
                nextafter(max(values), inf),
            )
            ref.pop("seed_only")
            if ref["schedule"] == "original":
                _check_interval(checked, lo, 1)
                _check_interval(checked.pop("synchronized"), lo, 1)
                for k in (
                    "attempted",
                    "defined",
                    "undefined",
                    "interval",
                    "synchronized",
                ):
                    checked[k] = ref[k]
        require(
            digest(checked) == digest(ref),
            "statistical grid disagrees with observations",
        )
