"""One-pass qualification of frozen point-stream predictions and source projections.

Adapted to the three AAI-A-1.0 diagnostic streams from M. A. Peppas's
production P-core layouts, predictive readback and N03 trace inputs.
"""

import gzip
import json
import math
import sqlite3
import struct
from array import array
from contextlib import closing
from dataclasses import asdict, dataclass
from hashlib import sha256
from itertools import groupby
from pathlib import Path

from .design import require
from .evaluation import Catalog, Point, evaluate, queries
from .evidence import unique
from .lineage import Target, digest, fields


@dataclass(frozen=True, slots=True)
class Event:
    """The released names drive marks. Contiguous indices drive inference."""

    event_id: int
    source: str
    destination: str
    src: int
    dst: int
    tick: int
    available: int
    feature: tuple[float, ...]

    @property
    def eid(self):
        return self.event_id

    def point(self):
        return Point(self.event_id, self.src, self.dst, self.tick)


def canonical(data):
    return json.dumps(
        data, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


def authenticated(path: Path, key: str, size: int):
    """Use these very bytes for decoding. A reopened pathname would permit substitution."""
    require(
        path.is_file() and not path.is_symlink() and path.stat().st_size == size,
        "payload size",
    )
    data = path.read_bytes()
    require(len(data) == size and sha256(data).hexdigest() == key, "payload identity")
    return data


def population(target: Target, features: dict, op):
    """Open the authenticated projection in memory, without a second file pass."""
    src = target.stream
    path, nbytes, *_ = src.source["identity"]["database"]
    width = features["source_width"]
    expected = (
        "identity-observed-v1" if width else "absent-edge-attributes-zero-carrier-v1"
    )
    fields(features, transform=expected, output_width=width or 1)
    warm, test = [], []
    partition = {s["split"]: s for s in src.data["splits"]}
    masks = {name: sha256() for name in partition}
    counts = {name: 0 for name in partition}
    saved = iter(op.events.values())
    unpack = struct.Struct("<" + "d" * width).unpack
    words = struct.Struct("<" + "f" * width)
    with closing(sqlite3.connect(":memory:")) as db:
        db.deserialize(authenticated(Path(path), src.data["processed_sha256"], nbytes))
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        nodes = tuple(
            db.execute(
                "SELECT node_id,map_index,destination_admissible FROM nodes ORDER BY map_index"
            )
        )
        index = unique((node, i - 1) for node, i, _ in nodes)
        require(
            len(index) == op.nodes and tuple(index.values()) == tuple(range(op.nodes)),
            "global node map",
        )
        catalog = tuple(i - 1 for _, i, d in nodes if d)
        require(
            len(catalog) == src.data["catalog"]["n_destinations"],
            "destination role map",
        )
        join = "LEFT JOIN features f ON f.feature_id=e.feature_ref" if width else ""
        attr = "f.values_f64_le" if width else "NULL"
        rows = db.execute(f"""SELECT e.event_id,e.source,e.destination,e.time_tick,e.split,{attr}
                            FROM events e {join} ORDER BY e.time_tick,e.event_id""")
        for eid, a, b, tick, part, blob in rows:
            require(
                type(a) is str and type(b) is str and type(eid) is int and eid > 0,
                "physical row type",
            )
            masks[part].update(eid.to_bytes(8, "big"))
            counts[part] += 1
            require(
                partition[part]["start_tick"] <= tick <= partition[part]["end_tick"],
                "partition cutoff",
            )
            # The frozen maps on these routes round observed doubles to float32.
            values = words.unpack(words.pack(*unpack(blob))) if width else (0.0,)
            require(all(map(math.isfinite, values)), "nonfinite edge features")
            event = Event(eid, a, b, index[a], index[b], tick, tick, values)
            if part == "test":
                test.append(event)
            else:
                history = next(saved, None)
                require(
                    history is not None
                    and (
                        history.eid,
                        history.src,
                        history.dst,
                        history.tick,
                        history.available,
                        history.feature,
                    )
                    == (eid, event.src, event.dst, tick, tick, values),
                    "restored warmup membership",
                )
                # Reuse the already loaded immutable FP32 row in the controlled owner.
                warm.append(
                    Event(eid, a, b, event.src, event.dst, tick, tick, history.feature)
                )
    require(
        next(saved, None) is None and counts == src.data["split_counts"],
        "complete warmup and test",
    )
    require(
        all(masks[k].hexdigest() == s["mask_sha256"] for k, s in partition.items()),
        "ordered split identities",
    )
    return tuple(warm), tuple(test), catalog


def contexts(events, catalog):
    compiled = Catalog(catalog)
    for _, group in groupby(events, key=lambda e: e.tick):
        members = tuple(group)
        yield members, queries((e.point() for e in members), compiled)


def operands(query):
    score = asdict(query.input)
    n = len(query.input.candidates) - 1
    usable = n - sum(query.mask)
    labels = {
        "query_id": query.query_id,
        "target_event_id": query.event_id,
        "orientation": "forward",
        "event_cluster_id": query.event_id,
        "weight": 1.0,
        "target": query.target,
        "horizon_ticks": 0,
        "cutoff": "time<r",
        "catalog_id": query.catalog_id,
        "sampling_id": "mt19937-sha256-query-v1",
        "mask": query.mask,
        "evaluator_mask_id": digest(query.mask),
        "layout_id": digest(score),
        "sampled_negatives": n,
        "admissible_negatives": usable,
        "exclusion_reason": None if usable else "NO_VALID_NEGATIVES",
    }
    return score, labels


def prediction(query, scores):
    obs = evaluate(query, scores)
    above = sum(
        sign > 0 and not masked
        for sign, masked in zip(obs.signs, query.mask, strict=True)
    )
    return {
        "scores": obs.scores,
        "strictly_higher": above,
        "positive_ties": len(obs.tied),
        "rank": obs.rank,
        "rr": obs.reciprocal_rank,
    }


class AuthenticatedStream:
    """Hash the compressed wire bytes as gzip consumes them."""

    def __init__(self, src):
        self.src = src
        self.sha = sha256()
        self.size = 0

    def read(self, n=-1):
        block = self.src.read(n)
        self.sha.update(block)
        self.size += len(block)
        return block


def read_predictions(
    file, info: dict, events: tuple, catalog: tuple, expected: dict | None
):
    """Validate every query against the physical source and the pinned producer totals.

    The caller may omit expected totals only for newly generated examples.
    Return first-group score words for an independent restored continuation.
    """
    wire = AuthenticatedStream(file)
    layouts, scores, first = sha256(), sha256(), sha256()
    values = array("d")
    groups = queries_seen = count = 0
    with gzip.GzipFile(fileobj=wire, mode="rb") as rows:
        for _, requests in contexts(events, catalog):
            groups += 1
            for query in requests:
                line = rows.readline(1_000_000)
                require(
                    line and len(line) < 1_000_000 and line.endswith(b"\n"),
                    "truncated or oversized prediction",
                )
                data = json.loads(line, object_pairs_hook=unique)
                q, labels = operands(query)
                vector = data["predictions"]["neural"]["scores"]
                pred = prediction(query, vector)
                # Compare the complete canonical record, including label and mask
                # types, signed score words, negative count and chunk boundaries.
                want = {
                    "score_input": q,
                    "evaluator": labels,
                    "predictions": {"neural": pred},
                }
                require(
                    line == canonical(want) + b"\n", "prediction layout, mask or rank"
                )
                frame = canonical([query.query_id, vector, pred["rr"]]) + b"\n"
                layouts.update(canonical(labels) + b"\n")
                scores.update(frame)
                if groups == 1:
                    first.update(frame)
                queries_seen += 1
                count += len(vector)
                if pred["rr"] is not None:
                    values.append(query.weight * pred["rr"])
        require(groups > 0 and not rows.read(1), "unexpected or absent prediction rows")
    fields(info, sha256=wire.sha.hexdigest(), bytes=wire.size)
    denominator = float(len(values))
    total = sum(values)
    observed = {
        "groups": groups,
        "physical_events": len(events),
        "queries": queries_seen,
        "candidate_scores": count,
        "eligible": len(values),
        "no_valid_negatives": queries_seen - len(values),
        "weighted_sum": total,
        "denominator": denominator,
        "mrr": total / denominator if denominator else None,
        "layouts_sha256": layouts.hexdigest(),
        "scored_rows_sha256": scores.hexdigest(),
    }
    if expected is not None:
        require(
            digest(observed) == digest(expected),
            "changed chronological support or prediction evidence",
        )
    return observed, first.hexdigest()
