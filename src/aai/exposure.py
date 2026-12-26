"""Owner-level comparisons and access evidence for the course diagnostic study.

The state, order and dependency definitions follow M. A. Peppas, Part A v1.3,
sections 6–7. The caller supplies live observations, before serialization.
"""

from collections import Counter
from itertools import combinations
from math import hypot, isfinite

from .design import require
from .evaluation import in_band


def _discrete(value):
    """Distinguish a changed sequence from an invalid scalar representation."""
    if isinstance(value, (tuple, list)):
        return tuple(_discrete(x) for x in value)
    require(
        type(value) in (str, bool, int) or type(value) is float and isfinite(value),
        "invalid state word",
    )
    return type(value), value


def _coordinates(left, right):
    if isinstance(right, (list, tuple)):
        require(
            isinstance(left, (list, tuple)) and len(left) == len(right),
            "misaligned bank",
        )
        for a, b in zip(left, right, strict=True):
            yield from _coordinates(a, b)
    else:
        require(
            type(left) is type(right) is float and isfinite(left) and isfinite(right),
            "invalid memory coordinate",
        )
        yield left, right


def compare_state(actual, reference, nodes, model):
    """Order and indices are discrete. Compare aligned memory coordinates in their own roles."""
    owners = {str(i) for i in range(nodes)}
    require(
        owners <= set(actual) == set(reference) <= owners | {"-1"},
        "state owner alignment",
    )
    changed, errors, ownerless = {}, {}, []
    applicable = Counter()
    for owner in sorted(reference, key=int):
        expected = reference[owner]
        fields = actual[owner]
        require(fields and set(fields) == set(expected), "component alignment")
        if owner != "-1":
            require(
                ("memory" in fields) == (model in ("M1", "M2", "M3")),
                "memory applicability",
            )
        differences = []
        for field, base in expected.items():
            label = field
            if model == "M2" and owner != "-1":
                label = ("user." if "previous_item" in expected else "item.") + field
            if owner != "-1":
                applicable[label] += 1
            if field == "memory":
                key = label if owner != "-1" else "sentinel.memory"
                err = errors.setdefault(
                    key,
                    {
                        "coordinates": 0,
                        "inside": 0,
                        "outside": 0,
                        "max_abs": 0.0,
                        "l2": 0.0,
                        "reference_l2": 0.0,
                    },
                )
                passed = True
                for a, b in _coordinates(fields[field], base):
                    delta = abs(a - b)
                    require(isfinite(delta), "invalid state subtraction")
                    ok = in_band(a, b)
                    passed &= ok
                    err["coordinates"] += 1
                    err["inside"] += int(delta > 0 and ok)
                    err["outside"] += int(not ok)
                    err["max_abs"] = max(err["max_abs"], delta)
                    err["l2"] = hypot(err["l2"], delta)
                    err["reference_l2"] = hypot(err["reference_l2"], b)
            else:
                passed = _discrete(fields[field]) == _discrete(base)
            if not passed:
                differences.append(label)
        if differences:
            if owner == "-1":
                ownerless = sorted(differences)
            else:
                changed[owner] = sorted(differences)
    for err in errors.values():
        err["relative_l2"] = err["l2"] / max(err["reference_l2"], 1e-12)
    return state_counts(changed, applicable) | {
        "ownerless": ownerless,
        "errors": errors,
    }


def state_counts(changed, applicable):
    """Exclusive patterns and their nonempty inclusive intersections."""
    components = dict.fromkeys(applicable, 0)
    patterns, intersections = Counter(), Counter()
    for fields in changed.values():
        patterns["+".join(fields)] += 1
        for field in fields:
            components[field] += 1
    for pattern, n in patterns.items():
        names = pattern.split("+")
        for size in range(2, len(names) + 1):
            for subset in combinations(names, size):
                intersections["+".join(subset)] += n
    return {
        "affected": len(changed),
        "changed": changed,
        "applicable": dict(applicable),
        "components": components,
        "intersections": dict(intersections),
        "patterns": dict(patterns),
    }


def read_fields(trace):
    return {
        (owner, field)
        for owner, fields in trace["components"].items()
        for field in fields
    }


def differences_read(trace, changed):
    observed = read_fields(trace)
    return [
        [int(owner), field]
        for owner in sorted(changed, key=int)
        for field in changed[owner]
        if (owner, field.split(".")[-1]) in observed
    ]


def _footprint(step):
    reads, writes = read_fields(step), set()
    for owner, before in step["before"].items():
        after = step["after"][owner]
        require(set(before) == set(after), "trace component alignment")
        for name, value in after.items():
            if before[name] != value or int(owner) in step["writes"]:
                writes.add((owner, name))
    if step["rng_before"] != step["rng_after"]:
        writes.add(("-1", "rng"))
        reads.add(("-1", "rng"))
    # A global cursor is both consumed and advanced by an insertion.
    reads.update(p for p in writes if p[0] == "-1")
    return reads, writes


def dependency(reference, swapped):
    """Compare operations by identity rather than by their two changed positions.

    Trace both paths. Disjoint endpoints are insufficient for independence.
    Report an access conflict even when it happens to leave a value unchanged.
    """
    base, branch = dict(reference), dict(swapped)
    require(
        len(base) == len(reference) == len(branch) == len(swapped)
        and base.keys() == branch.keys(),
        "dependency operation mismatch",
    )
    differing = [i for i, (l, r) in enumerate(zip(base, branch, strict=True)) if l != r]
    require(
        len(differing) == 2 and differing[1] == differing[0] + 1,
        "expected one adjacent swap",
    )
    pair = list(base)[differing[0] : differing[1] + 1]
    conflicts = set()
    first = None
    changed_writes, replacements, affected = [], [], set()
    for steps in (base, branch):
        (r1, w1), (r2, w2) = [_footprint(steps[i]) for i in pair]
        conflicts |= (w1 & (w2 | r2)) | (w2 & r1)
    for eid, b in branch.items():
        a = base[eid]
        reads, writes = _footprint(a)
        other_reads, other_writes = _footprint(b)
        for role, coords, side in (
            ("read", reads | other_reads, "before"),
            ("write", writes | other_writes, "after"),
        ):
            for owner, name in sorted(coords):

                def value(step, side=side, name=name, owner=owner):
                    return (
                        step["rng_" + side]
                        if name == "rng"
                        else step[side].get(owner, {}).get(name)
                    )

                changed_support = (
                    ((owner, name) in reads) != ((owner, name) in other_reads)
                    if role == "read"
                    else ((owner, name) in writes) != ((owner, name) in other_writes)
                )
                if changed_support or value(a) != value(b):
                    item = {"event": eid, "owner": int(owner), "field": name}
                    affected.add(int(owner))
                    if role == "read" and first is None:
                        first = item
                    if role == "write":
                        changed_writes.append(item)
        if a["evicted"] != b["evicted"] or a["retrieved"] != b["retrieved"]:
            replacements.append(
                {
                    "event": eid,
                    "reference": a["evicted"],
                    "swapped": b["evicted"],
                    "before": a["retrieved"],
                    "after": b["retrieved"],
                }
            )
    require(
        conflicts or not (first or changed_writes or replacements),
        "unexplained independent change",
    )
    return {
        "independent": not conflicts,
        "conflicts": [list(x) for x in sorted(conflicts)],
        "first_changed_read": first,
        "affected_owners": sorted(affected),
        "changed_writes": changed_writes,
        "replacements": replacements,
    }


def controls():
    """Constructed integer updates. No fitted model or release inputs are used."""

    def run(owners, order, state):
        steps = []
        for eid in order:
            owner = owners[eid]
            name = str(owner)
            before = {name: {"value": state[owner]}}
            state[owner] = 2 * state[owner] + eid
            steps.append(
                (
                    eid,
                    {
                        "reads": [owner],
                        "writes": [owner],
                        "components": {name: ["value"]},
                        "before": before,
                        "after": {name: {"value": state[owner]}},
                        "evicted": {},
                        "retrieved": {},
                        "rng_before": "fixed",
                        "rng_after": "fixed",
                    },
                )
            )
        return steps

    result = {}
    for kind, owners in (("independent", {1: 0, 2: 1}), ("noncommuting", {1: 0, 2: 0})):
        x, y = [0, 0], [0, 0]
        audit = dependency(run(owners, (1, 2), x), run(owners, (2, 1), y))
        require((x == y) == audit["independent"], "constructed dependency")
        result[kind] = dict(before=x, after=y, **audit)
    parent = [0, 0]
    child = parent.copy()
    run({1: 0, 2: 0}, (2, 1), child)
    untouched = parent.copy()
    run({3: 0}, (3,), parent)
    require(
        untouched == [0, 0] and parent == [3, 0], "discarded child changed continuation"
    )
    result["discarded"] = {"before": untouched, "after": parent, "child": child}
    # A reset between two observations conceals the positive-control divergence.
    result["transient"] = {
        "before": [0, 0],
        "between": result["noncommuting"],
        "after": [0, 0],
    }
    return result
