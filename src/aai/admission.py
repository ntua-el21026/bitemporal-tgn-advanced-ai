"""Member-level admission for AAI-A-1.0, independent of historical N02 status.

No module load accesses a model, starts a clock, or creates a decision. A
persisted decision identifies evidence for re-verification. It is never a
bearer credential. The generated namespace has its own inputs and lineage.
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import platform
import sys
import weakref
from dataclasses import dataclass
from hashlib import sha256
from importlib.metadata import version
from itertools import chain
from pathlib import Path
from typing import Any

from .design import read_design, require
from .evidence import read, save
from .lineage import digest, fields, numerical_class
from .plan import Unit, positions
from .readback import (
    Event,
    canonical,
    contexts,
    operands,
    population,
    prediction,
    read_predictions,
)
from .retrieval import Controlled, Index, Member, member


@dataclass(frozen=True, slots=True, weakref_slot=True, eq=False)
class Case:
    """One dedicated CPU owner. Reopen decisions in each fresh worker process."""

    model: str
    dataset: str
    seed: int
    op: Any
    events: tuple[Event, ...]
    warmup: tuple[Event, ...]
    catalog: tuple[int, ...]
    nodes: int
    decision: dict
    key: str
    namespace: str
    role: str
    chronology: tuple[str, ...]


# The guard is local to the reader. A copied object or locally rehashed JSON
# never conveys eligibility. Python code executing inside this process is trusted.
_issued = weakref.WeakKeyDictionary()


def _implementation():
    root = Path(__file__).parent
    core = (
        "admission",
        "readback",
        "retrieval",
        "lineage",
        "evidence",
        "design",
        "sources",
        "evaluation",
        "temporal",
    )
    sources = [root / (name + ".py") for name in core]
    from .scan import SOURCE, qualification

    sources.extend([root / "scan.py", SOURCE])
    sources.extend(sorted((root / "operators").rglob("*.py")))
    return digest(
        {str(p.relative_to(root)): sha256(p.read_bytes()).hexdigest() for p in sources}
        | {"live_scanner": qualification()}
    )


def _runtime():
    import torch

    require(
        not torch.is_autocast_enabled("cpu")
        and torch.get_default_dtype() == torch.float32
        and torch.get_float32_matmul_precision() == "highest",
        "FP32 CPU execution",
    )
    return {
        "python": sys.version,
        "platform": platform.platform(),
        "device_name": platform.machine(),
        "device": "cpu",
        "dtype": "float32",
        "torch": str(torch.__version__),
        "numpy": version("numpy"),
        "torch_geometric": version("torch-geometric"),
        "torch_scatter": version("torch-scatter"),
        "cuda_build": torch.version.cuda,
        "cudnn": None,
        "deterministic_algorithms": torch.are_deterministic_algorithms_enabled(),
        "tf32_cudnn": torch.backends.cudnn.allow_tf32,
        "tf32_matmul": torch.backends.cuda.matmul.allow_tf32,
        "cpu_threads": torch.get_num_threads(),
        "interop_threads": torch.get_num_interop_threads(),
    }


def _current(stored=None):
    observed = _runtime()
    # Host kernel release is recorded and bound to this decision. Its historical
    # value need not match. Dependency builds, architecture and numerical flags do.
    if stored is not None:
        numerical_class(stored, "cpu")
        fields(stored, **{k: v for k, v in observed.items() if k != "platform"})
    require(
        observed["deterministic_algorithms"]
        and observed["cpu_threads"] == observed["interop_threads"] == 1
        and not observed["tf32_cudnn"]
        and not observed["tf32_matmul"],
        "unqualified CPU settings",
    )
    return observed


def _probe(op, events, catalog, expected_first, continuation=None):
    """The scored instance, its untouched twin and a disposable scorer start at S0."""
    live = op.identity()
    a, b = op.fork(), op.fork()
    require(live == a.identity() == b.identity(), "restored live stores or generators")
    history = []
    for group, requests in contexts(events, catalog):
        before = a.identity()
        detached = b.fork()
        require(before == b.identity() == detached.identity(), "detached score state")
        signature = sha256()
        for request in requests:
            values, _ = a.score(request.input)
            other, _ = detached.score(request.input)
            require(
                canonical(values) == canonical(other), "non-reproducible detached score"
            )
            answer = prediction(request, values)
            signature.update(
                canonical([request.query_id, values, answer["rr"]]) + b"\n"
            )
        require(
            before == a.identity() == detached.identity() == b.identity(),
            "live score write or RNG advance",
        )
        if not history:
            require(
                signature.hexdigest() == expected_first, "chronological score words"
            )
            if continuation:
                fields(continuation, scored_rows_sha256=expected_first)
        history.append([before, signature.hexdigest()])
        if len(history) == 2:
            break
        for event in group:
            a.step(event)
            b.step(event)
        require(a.identity() == b.identity(), "continued live state")
        if continuation:
            fields(continuation, post_state_sha256=a.state_hash())
    require(
        len(history) == 2 and op.identity() == live, "qualification contaminated S0"
    )
    return {"initial": live, "post_score": history, "terminal": a.identity()}


def _original(study, ident, namespace):
    unit = Unit(*ident, None, "no_delay", "controls")
    return positions(study, unit, development=namespace == "development")


def _issue(
    namespace, role, ident, op, events, warm, catalog, proof, study, chronology=()
):
    ds, model, seed = ident
    require(
        ident in study.roster(role) and role in ("diagnosis", "recovery"),
        "undeclared member",
    )
    if role == "diagnosis":
        require(
            type(chronology) is tuple
            and len(chronology) == len(_original(study, ident, namespace))
            and all(type(row) is str for row in chronology)
            and digest(chronology) == proof["chronological"],
            "unbound historical reference operands",
        )
    decision = {
        "schema": "aai-admission-v1",
        "design": study.spec["id"],
        "namespace": namespace,
        "register": digest(
            [study.spec, study.cells, study.primary, study.extension, study.recovery]
        ),
        "role": role,
        "member": list(ident),
        "code": _implementation(),
        **proof,
    }
    key = digest(decision)
    case = Case(
        model,
        ds,
        seed,
        op,
        events,
        warm,
        catalog,
        op.nodes,
        decision,
        key,
        namespace,
        role,
        chronology,
    )
    _issued[case] = (
        key,
        id(op),
        id(events),
        id(warm),
        id(catalog),
        id(chronology),
        op.nodes,
        role,
        namespace,
        ident,
    )
    return case


def verify_case(case: Case):
    require(type(case) is Case and case in _issued, "unissued admission")
    require(
        _issued[case]
        == (
            case.key,
            id(case.op),
            id(case.events),
            id(case.warmup),
            id(case.catalog),
            id(case.chronology),
            case.nodes,
            case.role,
            case.namespace,
            (case.dataset, case.model, case.seed),
        )
        and digest(case.decision) == case.key,
        "changed course admission",
    )
    fields(case.decision, code=_implementation(), runtime=_current())
    require(
        case.op.identity() == case.decision["live"]["initial"], "changed admitted state"
    )
    return case


def _generated_events(dataset, stream, role="diagnosis"):
    actor = "person" if role == "recovery" else "actor"
    """Bounded development inputs. Actor identifiers are distinct from map indices."""
    width = {"collegemsg": 1, "mooc": 4, "wikipedia": 172}[dataset]
    events = []
    for group in range(-6, 24):
        t = stream["t0"] + (group + 6) * max(1, stream["lower"]["d"] // 3)
        for offset in range(2 if group in (1, 4, 9, 22) else 1):
            eid = len(events) + 1
            a = (group // 2) % 5
            b = 5 + (group + offset) % 9
            values = (
                (0.0,)
                if width == 1
                else tuple(((eid + i) % 13 - 6) / 8 for i in range(width))
            )
            events.append(Event(eid, f"{actor}-{a}", f"node-{b}", a, b, t, t, values))
    return tuple(events[:6]), tuple(events[6:])


def generated(
    model: str, dataset: str, seed: int = 27611, role: str = "diagnosis"
) -> Case:
    """Acquire one verified development capability. No historical evidence is read."""
    from . import operators

    study = read_design()
    ident = dataset, model, seed
    require(
        ident in study.roster(role)
        and type(seed) is int
        and role in ("diagnosis", "recovery"),
        "fixture route",
    )
    operators.configure_cpu()
    runtime = _current()
    count = {"collegemsg": 45, "mooc": 102, "wikipedia": 115}[dataset]
    catalog = tuple(range(0 if dataset == "collegemsg" else 5, count))
    warm, events = _generated_events(dataset, study.spec["streams"][dataset], role)
    op = operators.generated(model, dataset, seed, count, catalog)
    for event in warm:
        op.step(event)
    initial = op.identity()
    # Exercise safe restoration of the generated boundary. The decision binds
    # the logical representation, independent of container metadata.
    state = op.state_hash()
    op = op.resume(op.dump())
    require(
        op.identity() == initial and op.state_hash() == state, "generated restoration"
    )
    writer = op.fork()
    output = io.BytesIO()
    with gzip.GzipFile(fileobj=output, mode="wb", mtime=0) as encoded:
        for group, requests in contexts(events, catalog):
            for query in requests:
                x, labels = operands(query)
                scores, _ = writer.score(query.input)
                encoded.write(
                    canonical(
                        {
                            "score_input": x,
                            "evaluator": labels,
                            "predictions": {"neural": prediction(query, scores)},
                        }
                    )
                    + b"\n"
                )
            for event in group:
                writer.step(event)
    require(op.identity() == initial, "generated reference altered warm state")
    info = {"sha256": sha256(output.getbuffer()).hexdigest(), "bytes": output.tell()}
    output.seek(0)
    references = {}
    metrics, first = read_predictions(
        output,
        info,
        events,
        catalog,
        None,
        positions=_original(study, ident, "development"),
        references=references,
    )
    chronology = tuple(references.values())
    proof = {
        "chronological": digest(chronology),
        "runtime": runtime,
        "initial_state": state,
        "weights": op.weights_hash,
        "source": digest(
            [
                [e.eid, e.source, e.destination, e.tick, e.feature]
                for e in chain(warm, events)
            ]
        ),
        "rows": info["sha256"],
        "evaluator": digest(metrics),
        "live": _probe(op, events, catalog, first),
    }
    return _issue(
        "development", role, ident, op, events, warm, catalog, proof, study, chronology
    )


def _production(private: Path, ident: Member, role: str):
    from . import operators
    from .campaign import require_clock

    index = Index.open(private)
    require(
        role in ("diagnosis", "recovery") and ident in index.roles[role],
        "not a designated member",
    )
    clock = require_clock(private)
    reader = Controlled(index)
    target, item, docs, _ = reader.inspect(ident)
    row = item["observation"]
    require(
        row["metric_status"] == "supported"
        and row["accessible"]
        and not item["failures"],
        f"missing or invalid predictor inputs for {ident}",
    )
    fields(target.route["phase_devices"], frozen="cpu", s0="cpu", replay="cpu")
    operators.configure_cpu()
    runtime = _current(docs["s0_environment"])
    fields(docs["pcore_environment"], **docs["s0_environment"])

    def bulk(stage, name):
        entry = item["files"][stage][name]
        # The safe loader hashes these immutable bytes once against the
        # authenticated marker before decoding with weights_only=True.
        return Path(entry["paths"][0]).read_bytes()

    ds, model, seed = ident
    op = operators.restore(
        model,
        ds,
        seed,
        docs["population"]["operator"],
        bulk("training", "selected_weights"),
        bulk("s0", "snapshot"),
        selection=docs["training"]["selected"],
        s0=docs["s0"],
    )
    state = docs["s0"]
    require(
        op.identity() and op.state_hash() == state["restored_state_sha256"],
        "restored S0",
    )
    warm, events, catalog = population(target, docs["population"]["features"], op)
    entry = item["files"]["pcore"]["rows"]
    references = {}
    with Path(entry["paths"][0]).open("rb") as file:
        metrics, first = read_predictions(
            file,
            docs["pcore"]["rows"],
            events,
            catalog,
            docs["pcore"]["metrics"],
            positions=_original(index.study, ident, "production"),
            references=references,
        )
    chronology = tuple(references.values())
    proof = {
        "chronological": digest(chronology),
        "clock": clock,
        "target": target.identity,
        "sources": target.sources,
        "runtime": runtime,
        "database": target.stream.data["processed_sha256"],
        "source_summary": digest(target.stream.source),
        "freeze": target.freeze,
        "feature_transform": state["feature_transform_id"],
        "warmup": state["warmup"]["ordered_ids_sha256"],
        "initial_state": state["restored_state_sha256"],
        "weights": state["weights_sha256"],
        "evaluator": digest(metrics),
        "rows": entry["key"],
        "parents": item["parents"],
        "receipts": {
            s: {k: v["key"] for k, v in files.items()}
            for s, files in item["files"].items()
        },
        "live": _probe(op, events, catalog, first, state["continuation"]),
    }
    require(require_clock(private) == clock, "clock changed during qualification")
    return _issue(
        "production",
        role,
        ident,
        op,
        events,
        warm,
        catalog,
        proof,
        index.study,
        chronology,
    )


def decision_path(private: Path, ident: Member, role: str = "diagnosis"):
    ds, model, seed = ident
    require(
        role in ("diagnosis", "recovery") and ident in read_design().roster(role),
        "undeclared admission",
    )
    return private / "admissions" / role / ds / model / f"{seed}.json"


def qualify(
    private: Path, dataset: str, model: str, seed: int, role: str = "diagnosis"
) -> dict:
    from .fleet.preparation import compute

    if role == "recovery":
        from .recovery.store import Store

        require(
            Store(private, "production").has("assessment"),
            "diagnostic assessment required",
        )
    return compute(
        private, lambda: _qualify(private, dataset, model, seed, role), role=role
    )


def _qualify(private, dataset, model, seed, role):
    case = _production(private, (dataset, model, seed), role)
    path = decision_path(private, (dataset, model, seed), role)
    require(
        not path.exists() or digest(read(path)) == case.key,
        "conflicting course decision",
    )
    save(path, case.decision)
    if role == "diagnosis":
        from .sealed import seal_case

        seal_case(private, case)
        from .fleet.capsule import seal

        seal(private, case)
    return case.decision


def consume(private: Path, decision: dict, role: str = "diagnosis") -> Case:
    """Reconstruct the witnesses before allowing a trained execution."""
    require(type(decision) is dict, "decision record required")
    fields(decision, schema="aai-admission-v1", namespace="production", role=role)
    ident = tuple(decision["member"])
    path = decision_path(private, ident, role)
    require(path.is_file() and read(path) == decision, "unrecorded decision")
    case = _production(private, ident, role)
    require(case.key == digest(decision), "stale or substituted decision")
    return case


def qualify_set(private: Path, requested=None, role="diagnosis"):
    """Fail closed on an incomplete requested set while retaining individual decisions."""
    require(role in ("diagnosis", "recovery"), "role")
    roster = set(read_design().roster(role))
    keys = sorted(roster) if requested is None else list(requested)
    require(
        keys and set(keys) <= roster and len(keys) == len(set(keys)),
        "invalid requested population",
    )
    accepted, blocked = {}, {}
    for key in keys:
        try:
            accepted[key] = digest(qualify(private, *key, role))
        except (ValueError, OSError, KeyError) as error:
            blocked[key] = str(error)
    require(not blocked, f"unqualified requested members {blocked}")
    return {"members": accepted, "complete_role": set(accepted) == roster}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument(
        "--role", choices=("diagnosis", "recovery"), default="diagnosis"
    )
    parser.add_argument("--member", action="append", type=member, required=True)
    parser.add_argument("--qualify", action="store_true", required=True)
    args = parser.parse_args()
    from .recovery.host import shared

    with shared(args.private):
        result = qualify_set(args.private, args.member, args.role)
    print(
        json.dumps(
            {
                "qualified": len(result["members"]),
                "complete_role": result["complete_role"],
            }
        )
    )


if __name__ == "__main__":
    # All capability checks must use the same Case type and weak registry.
    from .admission import main as issue_decisions

    issue_decisions()
