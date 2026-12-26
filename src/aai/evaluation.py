"""Chronological P-core layout and evaluator of M. A. Peppas, Part A v1.3.

These are construction and calculation primitives, not evidence of acquisition.
Only ScoreInput crosses the predictor boundary. Query and Observation are
evaluator-side records for controlled use.
"""

import math
import random
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from json import dumps

from .temporal import Identity, horizon, physical_id, tick


def _digest(fields: tuple) -> str:
    payload = dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return sha256(payload.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class Point:
    """One event in the global zero-based map. tick is completion for contacts."""

    event_id: Identity
    source: int
    target: int
    tick: int

    def __post_init__(self):
        physical_id(self.event_id)
        tick(self.tick)
        if any(type(x) is not int or x < 0 for x in (self.source, self.target)):
            raise ValueError("Expected zero-based node indices")


@dataclass(frozen=True, slots=True)
class ScoreInput:
    source: int
    decision_time: int
    candidates: tuple[int, ...]
    chunks: tuple[tuple[int, int], ...]
    padding: str = "none"


@dataclass(frozen=True, slots=True)
class Query:
    input: ScoreInput
    query_id: str
    event_id: Identity
    orientation: str
    target: int
    weight: float
    mask: tuple[bool, ...]
    catalog_id: str


class Catalog:
    """Compile the destination role subset once. Its indices can contain gaps."""

    def __init__(self, indices: Iterable[int]):
        self.indices = tuple(sorted(indices))
        if not self.indices or any(type(i) is not int or i < 0 for i in self.indices):
            raise ValueError("Expected a nonempty catalog of zero-based node indices")
        if len(set(self.indices)) != len(self.indices):
            raise ValueError("Duplicate destination")
        self.identity = _digest(self.indices)

    def layout(self, query_id: str, target: int, prohibited: int | None):
        skipped = []
        for i in (target,) if prohibited is None else (target, prohibited):
            pos = bisect_left(self.indices, i)
            if pos == len(self.indices) or self.indices[pos] != i:
                raise ValueError("Target or contact endpoint outside catalog")
            skipped.append(pos)
        skipped.sort()
        # Sampling positions reproduces sampling the sorted filtered catalog
        # without materializing a separate large pool for every physical row.
        rng = random.Random(int(query_id, 16))
        n = len(self.indices) - len(skipped)
        candidates = [target]
        for position in rng.sample(range(n), min(100, n)):
            for gap in skipped:
                if position >= gap:
                    position += 1
            candidates.append(self.indices[position])
        rng.shuffle(candidates)
        return tuple(candidates)


def queries(
    group: Iterable[Point],
    catalog: Catalog | Iterable[int],
    *,
    contact_scale: int | None = None,
) -> tuple[Query, ...]:
    """Build all requests for one complete tick. Only HighSchool2013 sets contact_scale."""
    offset = horizon(contact_scale)
    group = tuple(group)
    if not group or len({e.tick for e in group}) != 1:
        raise ValueError("Expected one nonempty time group")
    if (
        len({e.event_id for e in group}) != len(group)
        or len({type(e.event_id) for e in group}) != 1
    ):
        raise ValueError("Duplicate or incompatible event IDs")
    if not isinstance(catalog, Catalog):
        catalog = Catalog(catalog)
    decision = tick(group[0].tick - offset)
    oriented = []
    positives = defaultdict(set)
    for e in sorted(group, key=lambda x: x.event_id):
        oriented.append((e.event_id, "forward", e.source, e.target))
        positives[e.source].add(e.target)
        if offset:
            if e.source == e.target:
                raise ValueError("Physical self-contact")
            oriented.append((e.event_id, "reverse", e.target, e.source))
            positives[e.target].add(e.source)

    result = []
    for eid, direction, src, dst in oriented:
        key = _digest(("development-query-v1", eid, direction, src, dst, decision))
        ids = catalog.layout(key, dst, src if offset else None)
        chunks = tuple(
            (start, min(len(ids), start + 32)) for start in range(0, len(ids), 32)
        )
        mask = tuple(node != dst and node in positives[src] for node in ids)
        result.append(
            Query(
                ScoreInput(src, decision, ids, chunks),
                key,
                eid,
                direction,
                dst,
                0.5 if offset else 1.0,
                mask,
                catalog.identity,
            )
        )
    return tuple(result)


@dataclass(frozen=True, slots=True)
class Observation:
    query: Query
    scores: tuple[float | int, ...]
    signs: tuple[int, ...]  # Candidate versus target, including masked positions.
    tied: tuple[int, ...]  # Eligible negatives tied with the target, in layout order.
    rank: float | None
    reciprocal_rank: float | None
    reason: str | None


def _finite(x: float | None) -> bool:
    return type(x) in (float, int) and math.isfinite(x)


def evaluate(query: Query, scores: Iterable[float | int]) -> Observation:
    """Apply the mask after scoring. Never round scores or tolerance-test ties."""
    scores = tuple(scores)
    ids = query.input.candidates
    if len(scores) != len(ids) or not all(map(_finite, scores)):
        raise ValueError("Nonfinite or incomplete score vector")
    position = ids.index(query.target)
    if (
        len(query.mask) != len(ids)
        or query.mask[position]
        or any(type(m) is not bool for m in query.mask)
    ):
        raise ValueError("Invalid evaluator mask")
    target = scores[position]
    signs = tuple((s > target) - (s < target) for s in scores)
    comparisons = [
        (node, sign)
        for node, sign, masked in zip(ids, signs, query.mask, strict=True)
        if not masked and node != query.target
    ]
    if not comparisons:
        return Observation(query, scores, signs, (), None, None, "NO_VALID_NEGATIVES")
    tied = tuple(node for node, sign in comparisons if sign == 0)
    rank = 1 + sum(sign > 0 for _, sign in comparisons) + len(tied) / 2
    return Observation(query, scores, signs, tied, rank, 1 / rank, None)


@dataclass(frozen=True, slots=True)
class MRR:
    offered: int
    eligible: int
    numerator: float
    denominator: float
    value: float | None
    reason: str | None


def weighted_mrr(observations: Iterable[Observation]) -> MRR:
    """Within a predictor, retain the offered and eligible orientation counts."""
    seen = set()
    weighted = []
    denominator = 0.0
    for obs in observations:
        query = obs.query
        if (
            query.query_id in seen
            or type(query.weight) is not float
            or query.weight not in (0.5, 1.0)
        ):
            raise ValueError("Duplicate query or invalid orientation weight")
        seen.add(query.query_id)
        if obs.reason == "NO_VALID_NEGATIVES" and obs.reciprocal_rank is None:
            continue
        if (
            obs.reason is not None
            or not _finite(obs.reciprocal_rank)
            or not 0 < obs.reciprocal_rank <= 1
        ):
            raise ValueError("Unsupported reciprocal rank")
        weighted.append(query.weight * obs.reciprocal_rank)
        denominator += query.weight
    numerator = sum(weighted, 0.0)
    return MRR(
        len(seen),
        len(weighted),
        numerator,
        denominator,
        numerator / denominator if denominator else None,
        None if denominator else "ZERO_ELIGIBLE_WEIGHT",
    )


def require_paired(left: Iterable[Observation], right: Iterable[Observation]) -> None:
    """Require the same ordered queries, targets, layouts, masks and eligible support."""
    seen = set()
    eligible = 0
    for a, b in zip(left, right, strict=True):
        if a.query != b.query or a.reason != b.reason or a.query.query_id in seen:
            raise ValueError("Unmatched or duplicate paired operand")
        seen.add(a.query.query_id)
        if a.reason is None:
            eligible += 1
        elif a.reason != "NO_VALID_NEGATIVES":
            raise ValueError("Invalid paired observation")
    if not eligible:
        raise ValueError("No common eligible support")


def in_band(value: float, reference: float) -> bool:
    """Continuous state only. Invalid numbers must not count as discrepancies."""
    if not _finite(value) or not _finite(reference):
        raise ValueError("Nonfinite state comparison")
    return abs(value - reference) <= 1e-5 + 1e-4 * abs(reference)
