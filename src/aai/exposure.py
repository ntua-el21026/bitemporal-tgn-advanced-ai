"""Owner-level comparisons and access evidence for the course diagnostic study.

The state, order and dependency definitions follow M. A. Peppas, Part A v1.3,
sections 6–7. The caller supplies live observations, before serialization.
"""

from collections import Counter, defaultdict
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


def _aligned_words(left, right):
    """Flat event and neighbor sequences dominate complete history readback."""
    if (
        type(left) in (tuple, list)
        and type(right) in (tuple, list)
        and left == right
        and all(type(x) is int for x in left)
        and all(type(x) is int for x in right)
    ):
        return True
    return _discrete(left) == _discrete(right)


def _memory_error(left, right, err):
    """Keep the original coordinate order, reference tolerance and norm recurrence."""
    if (
        type(left) in (tuple, list)
        and type(right) in (tuple, list)
        and len(left) == len(right)
        and all(type(v) is float and isfinite(v) for v in left)
        and all(type(v) is float and isfinite(v) for v in right)
    ):
        # In particular, equal integer and float values cannot use this shortcut.
        pairs = zip(left, right, strict=True)
    else:
        pairs = _coordinates(left, right)
    if err is None:
        # Even after a discrepancy, check every remaining word and subtraction.
        passed = True
        for a, b in pairs:
            if a != b:
                require(isfinite(a - b), "invalid state subtraction")
                if not in_band(a, b):
                    passed = False
        return passed
    n = inside = outside = 0
    peak, norm, reference = err["max_abs"], err["l2"], err["reference_l2"]
    for a, b in pairs:
        n += 1
        if b:
            reference = hypot(reference, b)
        if a == b:
            continue
        delta = abs(a - b)
        require(isfinite(delta), "invalid state subtraction")
        if in_band(a, b):
            inside += 1
        else:
            outside += 1
        peak = max(peak, delta)
        norm = hypot(norm, delta)
    err["coordinates"] += n
    err["inside"] += inside
    err["outside"] += outside
    err.update(max_abs=peak, l2=norm, reference_l2=reference)
    return outside == 0


def compare_state(actual, reference, nodes, model, *, collect_errors=True):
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
            if field == "memory" and not collect_errors:
                passed = _memory_error(fields[field], base, None)
            elif field == "memory":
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
                passed = _memory_error(fields[field], base, err)
            else:
                passed = _aligned_words(fields[field], base)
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


def divergence_sets(changed):
    """Partition the original owner union, including JODIE role-specific labels."""
    incidence, other, retrieved = set(), set(), set()
    for owner, fields in changed.items():
        for field in fields:
            (incidence if field.rsplit(".", 1)[-1] == "incidence" else other).add(owner)
            if field == "retrieved":
                retrieved.add(owner)
    only = incidence - other
    require(
        only | other == changed.keys() and len(only) + len(other) == len(changed),
        "owner partition does not close",
    )
    return {
        "incidence_only": only,
        "other": other,
        "overlap": incidence & other,
        "retrieved": retrieved,
    }


def retrieval_sets(left, right):
    """Registered query-level support and flattened, ordered physical IDs by owner."""
    support = {
        owner
        for trace in (left, right)
        for owner, fields in trace["components"].items()
        if "neighbors" in fields or owner in trace["retrieved"]
    }
    a, b = left["retrieved"], right["retrieved"]
    changed = {i for i in a.keys() | b.keys() if a.get(i) != b.get(i)}
    require(changed <= support, "retrieval change outside observed support")
    return support, changed


def lookup_changes(left, right):
    """Supplementary comparison preserving each indexed lookup and its cutoff.

    The history sampler records cache misses. Repeated uses of the same
    cached result do not count as additional retrievals. TGN exposes one
    ordered loader row per requested owner, common to all chunks.
    """

    def boundaries(trace):
        lookups = defaultdict(list)
        for owner, tick, events in trace.get("lookups", ()):
            lookups[str(owner)].append((tick, tuple(events)))
        return lookups

    a, b = boundaries(left), boundaries(right)
    if not (a or b):
        return retrieval_sets(left, right)[1]
    return {i for i in a.keys() | b.keys() if a.get(i) != b.get(i)}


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
    sets = divergence_sets(changed)
    require(
        all(n <= applicable[k] for k, n in components.items()), "component denominator"
    )
    return {
        **{key: len(sets[key]) for key in ("incidence_only", "other", "overlap")},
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


def potential_differences_read(trace, changed):
    """Stored field changes at queried addresses, before temporal selection."""
    observed = read_fields(trace)
    return [
        [int(owner), field]
        for owner in sorted(changed, key=int)
        for field in changed[owner]
        if (owner, field.split(".")[-1]) in observed
    ]


def differences_read(trace, changed):
    """Direct score inputs. The paired caller adds actual retrieved differences.

    An indexed history access need not return the entire stored neighborhood.
    An untruncated TGN loader read uses the live bounded row directly.
    """
    fields = potential_differences_read(trace, changed)
    if trace.get("lookups"):
        return [r for r in fields if r[1] not in ("neighbors", "indexes")]
    return fields


def _coordinates_of(mapping):
    return {(owner, field) for owner, fields in mapping.items() for field in fields}


def _stored(step, side, coord):
    owner, field = coord
    if field == "rng":
        return step["rng_" + side]
    row = step[side][owner]
    if field.startswith("messages."):
        return row["messages"][("messages.source", "messages.destination").index(field)]
    return row[field]


def _mutations(step):
    """Changes within one operation, independently of its declared writes."""
    changes = set()
    require(step["before"].keys() == step["after"].keys(), "trace owner alignment")
    for owner, before in step["before"].items():
        after = step["after"][owner]
        require(before.keys() == after.keys(), "trace component alignment")
        for field, value in before.items():
            if field == "messages":
                for role, a, b in zip(
                    ("source", "destination"), value, after[field], strict=True
                ):
                    if a != b:
                        changes.add((owner, "messages." + role))
            elif value != after[field]:
                changes.add((owner, field))
    if step["rng_before"] != step["rng_after"]:
        changes.add(("-1", "rng"))
    return changes


def _footprint(step):
    reads, writes = read_fields(step), _coordinates_of(step["write_fields"])
    maintenance = _coordinates_of(step.get("maintenance", {}))
    possible = _coordinates_of(step.get("potential_messages", {}))
    if step["rng_before"] != step["rng_after"]:
        writes.add(("-1", "rng"))
        reads.add(("-1", "rng"))
    changes = _mutations(step)
    require(changes <= writes, "mutation outside operation writes")
    return reads, maintenance, possible, writes, changes


def _changed(a, b, x, y, side):
    def value(step, key):
        if side == "maintenance":
            return step[side][key[0]][key[1]]
        return _stored(step, side, key)

    return (x ^ y) | {k for k in x & y if value(a, k) != value(b, k)}


def _observation(eid, position, coords, affected):
    # Sorting is only for serialization. No ordering within an operation is observed.
    return {
        "event": eid,
        "position": position,
        "after": max(0, position - 2),
        "read_owners": len({owner for owner, _ in coords if owner != "-1"}),
        "affected_owners": len(affected),
        "fields": sorted({field for _, field in coords}),
        "coordinates": [[int(owner), field] for owner, field in sorted(coords)],
    }


def dependency(reference, swapped):
    """Compare identical events in swapped-path order.

    Conflicts include an attempted write even when the value is unchanged.
    Potential conflicts additionally allow every role slot at an endpoint.
    Neither access criterion by itself establishes an effect on an answer.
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
    conflicts, potential = set(), set()
    first = dict.fromkeys(
        (
            "first_changed_read",
            "first_owner_read",
            "first_global_read",
            "first_maintenance_read",
        )
    )
    changed_writes, replacements, affected = [], [], set()
    storage_changes = owner_storage_changes = 0
    witnesses = []
    for steps in (base, branch):
        path = {eid: _footprint(step) for eid, step in steps.items()}
        witnesses.append(path)
        (r1, m1, p1, w1, _), (r2, m2, p2, w2, _) = [path[i] for i in pair]
        conflicts |= (w1 & (w2 | r2 | m2)) | (w2 & (r1 | m1))
        potential |= (w1 & p2) | (w2 & p1)
    for position, (eid, b) in enumerate(branch.items()):
        a = base[eid]
        reads, maintenance, _, writes, _ = witnesses[0][eid]
        other_reads, other_maintenance, _, other_writes, changed = witnesses[1][eid]
        storage_changes += len(changed)
        owner_storage_changes += sum(owner != "-1" for owner, _ in changed)
        inputs = _changed(a, b, reads, other_reads, "before")
        copied = _changed(a, b, maintenance, other_maintenance, "maintenance")
        outputs = _changed(a, b, writes, other_writes, "after")
        changed = {int(i) for i, _ in inputs | copied | outputs if i != "-1"}
        global_inputs = {k for k in inputs if k[0] == "-1"}
        for label, coords in (
            ("first_changed_read", inputs),
            ("first_global_read", global_inputs),
            ("first_owner_read", inputs - global_inputs),
            ("first_maintenance_read", copied),
        ):
            if coords and first[label] is None:
                first[label] = _observation(
                    eid, position - differing[0] + 1, coords, changed
                )
        affected.update(changed)
        changed_writes.extend(
            {"event": eid, "owner": int(owner), "field": name}
            for owner, name in sorted(outputs)
        )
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
        conflicts or not (any(first.values()) or changed_writes or replacements),
        "unexplained independent change",
    )
    return {
        **first,
        "independent": not conflicts,
        "conflicts": [list(x) for x in sorted(conflicts)],
        "potential_conflicts": [list(x) for x in sorted(potential | conflicts)],
        "affected_owners": sorted(affected),
        "changed_writes": changed_writes,
        "storage_changes": storage_changes,
        "owner_storage_changes": owner_storage_changes,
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
                        "write_fields": {name: ["value"]},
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
