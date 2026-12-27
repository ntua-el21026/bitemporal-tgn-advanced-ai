"""Authenticated projection for model-free, post-acquisition reduction.

The issuing CPU process witnesses the admission once. A reduction process
accepts only the signed witness, the same recorded decision, and the same
source bytes. It neither restores a predictor nor requires a running clock.
"""

import hmac
import json
import sqlite3
import weakref
from contextlib import closing
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from .admission import _implementation, _original, decision_path, verify_case
from .design import read_design, require
from .evidence import current_summary, read, unique
from .journal import Journal, atomic
from .lineage import digest, fields
from .readback import Event, authenticated, canonical
from .retrieval import Member
from .sources import FREEZE


@dataclass(frozen=True, slots=True, eq=False, weakref_slot=True)
class Projection:
    """Immutable physical operands only. No weights, edge features or model methods."""

    dataset: str
    model: str
    seed: int
    key: str
    nodes: int
    catalog: tuple[int, ...]
    warmup: tuple[Event, ...]
    events: tuple[Event, ...]
    chronology: tuple[str, ...]
    role: str = "diagnosis"
    namespace: str = "production"


_issued = weakref.WeakKeyDictionary()


def verify_sealed(case: Projection):
    require(type(case) is Projection and case in _issued, "unissued projection")
    return case


def _name(journal, member):
    return journal.base / "admission" / digest(member)


def _signed(journal, path):
    raw = path.read_bytes()
    require(
        len(raw) > 32 and hmac.compare_digest(journal.sign(raw[32:]), raw[:32]),
        "witness authentication",
    )
    return json.loads(raw[32:], object_pairs_hook=unique)


def seal_case(root: Path, case):
    """Call in the issuing owner before the first production group commit."""
    from .campaign import require_clock

    verify_case(case)
    require(
        case.namespace == "production" and case.role == "diagnosis",
        "trained diagnosis only",
    )
    fields(case.decision, clock=require_clock(root))
    member = case.dataset, case.model, case.seed
    require(digest(read(decision_path(root, member))) == case.key, "changed decision")
    journal = Journal(root, "production")
    path = _name(journal, member)
    receipt = {
        "schema": "n03-signed-admission-v1",
        "decision": case.key,
        "nodes": case.nodes,
        "catalog": digest(case.catalog),
        "chronology": list(case.chronology),
        "warmup": len(case.warmup),
        "events": len(case.events),
    }
    if not path.exists():
        body = canonical(receipt)
        try:
            atomic(path, journal.sign(body) + body, new=True)
        except FileExistsError:
            pass
    require(_signed(journal, path) == receipt, "conflicting member witness")


@lru_cache(maxsize=1)
def _projection(path: Path, pin: str, size: int):
    """Share one verified immutable event projection across members of the same stream."""
    with closing(sqlite3.connect(":memory:")) as db:
        db.deserialize(authenticated(path, pin, size))
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        nodes = tuple(
            db.execute(
                "SELECT node_id,map_index,destination_admissible FROM nodes ORDER BY map_index"
            )
        )
        indices = unique((node, i - 1) for node, i, _ in nodes)
        require(tuple(indices.values()) == tuple(range(len(nodes))), "node map")
        catalog = tuple(i - 1 for _, i, allowed in nodes if allowed)
        warmup, events = [], []
        for eid, a, b, t, split in db.execute(
            "SELECT event_id,source,destination,time_tick,split FROM events ORDER BY time_tick,event_id"
        ):
            require(split in ("train", "validation", "test"), "physical partition")
            rows = events if split == "test" else warmup
            rows.append(Event(eid, a, b, indices[a], indices[b], t, t, ()))
    return len(nodes), catalog, tuple(warmup), tuple(events)


def open_case(root: Path, member: Member) -> Projection:
    """Read an authenticated diagnosis case, including after the acquisition deadline."""
    journal = Journal(root, "production")
    study = read_design()
    require(member in study.roster("diagnosis"), "undeclared diagnosis")
    decision = read(decision_path(root, member))
    seal = _signed(journal, _name(journal, member))
    fields(seal, schema="n03-signed-admission-v1", decision=digest(decision))
    fields(
        decision,
        schema="aai-admission-v1",
        namespace="production",
        role="diagnosis",
        design=study.spec["id"],
        member=list(member),
        freeze=FREEZE,
        code=_implementation(),
        register=digest(
            [study.spec, study.cells, study.primary, study.extension, study.recovery]
        ),
        clock=_signed(journal, journal.base / "clock"),
    )
    ds, model, seed = member
    source = current_summary(root / "sources", ds)
    chronology = tuple(seal["chronology"])
    require(
        len(chronology) == len(_original(study, member, "production"))
        and all(type(row) is str for row in chronology),
        "historical reference population",
    )
    fields(decision, source_summary=digest(source), chronological=digest(chronology))
    path, size, *_ = source["identity"]["database"]
    nodes, catalog, warmup, events = _projection(Path(path), decision["database"], size)
    fields(
        seal,
        nodes=nodes,
        catalog=digest(catalog),
        warmup=len(warmup),
        events=len(events),
    )
    case = Projection(
        ds, model, seed, seal["decision"], nodes, catalog, warmup, events, chronology
    )
    _issued[case] = True
    return case


def development_projection(case):
    """Project an issued development admission for model-free verification."""
    verify_case(case)
    require(
        case.namespace == "development" and case.role == "diagnosis", "wrong projection"
    )

    def rows(events):
        return [
            [e.eid, e.source, e.destination, e.src, e.dst, e.tick, e.available]
            for e in events
        ]

    return canonical(
        [
            case.key,
            case.dataset,
            case.model,
            case.seed,
            case.catalog,
            case.nodes,
            rows(case.events),
            rows(case.warmup),
            case.chronology,
        ]
    )


def receive_development(payload, grant):
    """Open only the writer's development projection, never a production witness."""
    key, ds, model, seed, catalog, nodes, events, warm, chronology = json.loads(payload)
    require(
        grant["namespace"] == "development"
        and grant["admission"] == key
        and grant["task"]["member"] == f"{ds}/{model}/{seed}",
        "wrong projection identity",
    )
    case = Projection(
        ds,
        model,
        seed,
        key,
        nodes,
        tuple(catalog),
        tuple(Event(*e, ()) for e in warm),
        tuple(Event(*e, ()) for e in events),
        tuple(chronology),
        namespace="development",
    )
    _issued[case] = True
    return case
