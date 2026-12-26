"""Lossless untimed N03 evidence relative to an authenticated S0 observation.

The journal owns authentication, predecessor selection and the restart bound.
This codec uses only the signed observation and physical projection on read.
It does not load a predictor, infer a score or grant scientific eligibility.
"""

import json
import struct
from base64 import b64decode, b64encode
from collections import Counter
from dataclasses import asdict, dataclass
from itertools import groupby
from weakref import WeakKeyDictionary

from .design import require
from .evaluation import Catalog, Point, queries
from .lineage import digest

_VERSION = "n03-sparse-v1"
_prepared = WeakKeyDictionary()


@dataclass(frozen=True)
class _Base:
    pin: str
    state: dict
    warm_nodes: list
    catalog: Catalog
    positions: dict
    groups: tuple


def seed(case):
    """Observe the immutable owner once, before any processing of the suffix."""
    return {"version": _VERSION, "member": case.key, "state": case.op.live()}


def _copy_rows(rows):
    # No decoded arm can mutate a cached or predecessor row through an alias.
    return {
        owner: {name: v.copy() if isinstance(v, list) else v for name, v in row.items()}
        for owner, row in rows.items()
    }


def prepare(case, seed):
    """Register a signed member observation for the lifetime of this issued case."""
    require(
        seed["version"] == _VERSION
        and seed["member"] == case.key
        and set(seed["state"]) == {"-1", *map(str, range(case.nodes))},
        "incompatible S0 observation",
    )
    pin = digest(seed)
    if case in _prepared:
        require(_prepared[case].pin == pin, "substituted S0 observation")
        return
    positions = {e.eid: i for i, e in enumerate(case.events)}
    require(len(positions) == len(case.events), "duplicate test event")
    _prepared[case] = _Base(
        pin,
        _copy_rows(seed["state"]),
        sorted({n for e in case.warmup for n in (e.src, e.dst)}),
        Catalog(case.catalog),
        positions,
        tuple(tuple(group) for _, group in groupby(case.events, key=lambda e: e.tick)),
    )


def _dependency(base, previous):
    if previous is None:
        return [base.pin]
    return [
        base.pin,
        previous["unit"],
        previous["group"],
        previous["binding"],
        previous["post"]["summary"]["_operand"],
        digest(previous["boundary"]),
    ]


def _layout(base, group):
    points = [Point(e.eid, e.src, e.dst, e.tick) for e in base.groups[group]]
    return [asdict(q) for q in queries(points, base.catalog)]


def _memory(values):
    # Exact IEEE words preserve signed zeros that compare equal in Python.
    return struct.pack(f"<{len(values)}d", *values)


def _changes(current, old):
    """Splice suffixes of list fields. Retain every changed memory word exactly."""
    require(current.keys() == old.keys(), "owner coverage")
    changes = {}
    for owner, row in current.items():
        prior = old[owner]
        require(row.keys() == prior.keys(), "owner fields")
        delta = {}
        for field, value in row.items():
            first = prior[field]
            if field == "memory":
                raw = _memory(value)
                if raw != _memory(first):
                    delta[field] = b64encode(raw).decode("ascii")
            elif value != first:
                if isinstance(value, list):
                    # Warm incidence and unbounded neighbor histories stay at S0.
                    keep = len(first) if value[: len(first)] == first else 0
                    if not keep:
                        for a, b in zip(first, value, strict=False):
                            if a != b:
                                break
                            keep += 1
                    delta[field] = [keep, *value[keep:]]
                else:
                    delta[field] = value
        if delta:
            changes[owner] = delta
    return changes


def _apply(old, changes):
    current = _copy_rows(old)
    for owner, delta in changes.items():
        row = current[owner]
        for field, value in delta.items():
            if field == "memory":
                row[field] = list(
                    struct.unpack(
                        f"<{len(row[field])}d", b64decode(value, validate=True)
                    )
                )
            elif isinstance(row[field], list):
                keep = value[0]
                require(
                    type(keep) is int and 0 <= keep <= len(row[field]),
                    "invalid state splice",
                )
                row[field][keep:] = value[1:]
            else:
                row[field] = value
    return current


def _branches(base, previous, record):
    """An acyclic graph of state references, never a substitution of arm results."""
    prior = previous["post"]["probe"]["arms"] if previous is not None else {}
    pre = record["pre"]["probe"]["arms"]
    post = record["post"]["probe"]["arms"]
    yield pre, "D", prior.get("D", {"state": base.state})
    yield pre, "CP", prior.get("CA", pre["D"])
    yield post, "D", pre["D"]
    yield post, "CA", pre["CP"] if prior else post["D"]
    yield post, "CP", post["CA"]
    yield post, "CH", post["CA"]
    yield pre, "CA", post["CA"]
    yield pre, "CH", post["CH"]


def _counts(arm):
    reads, writes = arm["read_counts"], arm["write_counts"]
    current = Counter(str(n) for a in arm["access"] for n in a["reads"])
    require(all(reads.get(i, 0) >= n for i, n in current.items()), "missing reads")
    return {
        "reads": sorted(int(i) for i, n in reads.items() if n > current[i]),
        "updated": sorted(map(int, writes)),
        "current": sorted(map(int, current)),
    }


def _pack_arm(arm, prior):
    counts = _counts(arm)
    require(all(arm[k] == v for k, v in counts.items()), "inconsistent access counters")
    result = {
        "state": _changes(arm["state"], prior["state"]),
        "pin": arm["pin"],
        "scores": arm["scores"],
        "access": arm["access"],
    }
    for k in ("read_counts", "write_counts"):
        before = prior.get(k, {})
        result[k] = {i: n for i, n in arm[k].items() if n != before.get(i)}
        result[k].update(dict.fromkeys(before.keys() - arm[k].keys(), None))
    require(
        arm.keys() == result.keys() | counts.keys() | {"history"},
        "unexpected arm field",
    )
    return result


def _unpack_arm(data, prior):
    arm = data | {"state": _apply(prior["state"], data["state"])}
    for k in ("read_counts", "write_counts"):
        counts = prior.get(k, {}).copy()
        for owner, value in data[k].items():
            if value is None:
                del counts[owner]
            else:
                counts[owner] = value
        arm[k] = counts
    arm.update(_counts(arm))
    return arm


def _prefix(previous):
    return previous["post"]["probe"]["history"]["P"] if previous is not None else []


def _order(base, post, previous):
    """One exact incorporation permutation, in test-row offsets and delay ticks."""
    prefix = _prefix(previous)
    ordered = post["history"]["P"]
    require(ordered[: len(prefix)] == prefix, "broken processed prefix")
    delta = []
    pos = 0
    for eid, tick, available in ordered[len(prefix) :]:
        index = base.positions[eid]
        delta.extend((index - pos, available - tick))
        pos = index
    return delta


def _histories(case, previous, delta, before, tick):
    processed = list(_prefix(previous))
    pos = 0
    for gap, delay in zip(delta[::2], delta[1::2], strict=True):
        pos += gap
        require(0 <= pos < len(case.events), "invalid event position")
        e = case.events[pos]
        processed.append([e.eid, e.tick, e.tick + delay])
    require(
        len(_prefix(previous)) <= before <= len(processed), "invalid pre-score prefix"
    )
    assigned = {eid: a for eid, _, a in processed}
    historical = []
    available = []
    for e in case.events:
        if e.tick >= tick:
            break
        row = [e.eid, e.tick, assigned.get(e.eid, e.tick)]
        historical.append(row)
        if e.eid in assigned:
            available.append(row)
    for phase, p in (("pre", processed[:before]), ("post", processed)):
        probe = {"P": p, "A": available, "H": historical}
        arms = {
            "D": p,
            "CP": sorted(p, key=lambda x: (x[1], x[0])),
            "CA": available,
            "CH": historical,
        }
        yield phase, probe, arms


def _common(record, base, previous, case):
    pre, post = (record[k]["probe"] for k in ("pre", "post"))
    order = _order(base, post, previous)
    n = len(pre["history"]["P"])
    static = {
        "catalog": case.catalog,
        "warm_nodes": base.warm_nodes,
        "queries": _layout(base, record["group"]),
    }
    for phase, h, arms in _histories(case, previous, order, n, post["tick"]):
        p = record[phase]["probe"]
        require(
            p["phase"] == phase
            and p["history"] == h
            and p["warm_nodes"] == static["warm_nodes"]
            and tuple(p["catalog"]) == case.catalog
            and digest(p["queries"]) == digest(static["queries"])
            and all(p["arms"][k]["history"] == v for k, v in arms.items()),
            "inconsistent layout or physical history",
        )
    fields = {
        k: v for k, v in pre.items() if k not in {*static, "phase", "arms", "history"}
    }
    require(
        fields
        == {
            k: v
            for k, v in post.items()
            if k not in {*static, "phase", "arms", "history"}
        },
        "unexpected phase-specific operands",
    )
    return {"before": n, "order": order, "common": fields}


def _boundary(record):
    post = record["post"]["probe"]
    d, ca = post["arms"]["D"], post["arms"]["CA"]
    return {
        "pin": d["pin"],
        "reads": d["read_counts"],
        "writes": d["write_counts"],
        "reference": sorted(
            set(post["prior_reads"]).union(
                *(ca[k] for k in ("current", "reads", "updated"))
            )
        ),
        "processed": [r[0] for r in post["history"]["P"]],
    }


def encode_group(record, previous, case):
    """Encode an acquired request after physical validation, before signing."""
    base = _prepared[case]
    meta = {k: v for k, v in record.items() if k not in {"pre", "post", "boundary"}}
    packed = {"dependency": _dependency(base, previous), "meta": meta}
    if "special" in record:
        return packed
    packed.update(_common(record, base, previous, case))
    packed["arms"] = [
        _pack_arm(arms[k], prior)
        for arms, k, prior in _branches(base, previous, record)
    ]
    packed["summaries"] = {}
    for phase in ("pre", "post"):
        row = record[phase]["summary"]
        actual = record[phase]["probe"]["arms"]["D"]
        counts = {"read_counts", "write_counts"}
        require(all(row[k] == actual[k] for k in counts), "incorrect score counters")
        packed["summaries"][phase] = {k: v for k, v in row.items() if k not in counts}
    bound = _boundary(record)
    cursor = record["boundary"]["cursor"]
    require(
        list(cursor["processed"]) == bound.pop("processed")
        and record["boundary"] == bound | {"cursor": cursor},
        "inconsistent post-score boundary",
    )
    packed["cursor"] = {k: v for k, v in cursor.items() if k != "processed"}
    return packed


def decode_group(payload, previous, case):
    """Reconstruct JSON operands. The reader must still apply read_request."""
    base = _prepared[case]
    require(
        payload["dependency"] == _dependency(base, previous), "wrong group dependency"
    )
    record = dict(payload["meta"])
    if "special" in record:
        return record
    static = {
        "catalog": list(case.catalog),
        "warm_nodes": base.warm_nodes.copy(),
        "queries": json.loads(json.dumps(_layout(base, record["group"]))),
    }
    common = payload["common"]
    for phase in ("pre", "post"):
        record[phase] = {"probe": common | static | {"phase": phase, "arms": {}}}
    for data, (arms, k, prior) in zip(
        payload["arms"], _branches(base, previous, record), strict=True
    ):
        arms[k] = _unpack_arm(data, prior)
    for phase, h, arms in _histories(
        case, previous, payload["order"], payload["before"], common["tick"]
    ):
        p = record[phase]["probe"]
        p["history"] = h
        for k, history in arms.items():
            p["arms"][k]["history"] = history
        record[phase]["summary"] = payload["summaries"][phase] | {
            k: p["arms"]["D"][k] for k in ("read_counts", "write_counts")
        }
    boundary = _boundary(record)
    boundary["cursor"] = payload["cursor"] | {"processed": boundary.pop("processed")}
    record["boundary"] = boundary
    return record
