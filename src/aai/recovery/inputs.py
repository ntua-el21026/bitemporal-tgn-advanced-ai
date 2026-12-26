"""Bind a role-specific recovery admission to the matched workload, once per route."""

from dataclasses import asdict
from hashlib import sha256
from types import SimpleNamespace

from .. import admission
from ..design import read_design, require
from ..evidence import read
from ..lineage import digest, fields
from ..readback import Event
from . import workload
from .ledger import warm_roles

ROUTES = {"M1": ("collegemsg", "M1", 27611), "M2": ("mooc", "M2", 27611)}


def _decision(store, member, role):
    return read(admission.decision_path(store.root, member, role))


def _event(row):
    return Event(**(row | {"feature": tuple(row["feature"])}))


def _materialize(store, case):
    """The measured policy pool is distinct from this fixed, read-only S0."""
    admission.verify_case(case)
    require(
        case.namespace == store.namespace and case.role == "recovery",
        "recovery capability",
    )
    model = case.model
    key = f"inputs/{model}/warm"
    if store.has(key):
        blob = store.get(key, binary=True)
        require(
            case.op.resume(blob).identity() == case.op.identity(),
            "warm installation",
        )
    else:
        blob = case.op.dump()
        store.put(key, blob, binary=True)
    return {
        "decision": case.decision,
        "catalog": case.catalog,
        "nodes": case.nodes,
        "config": case.op.op.config,
        "initial": sha256(blob).hexdigest(),
        "events": [asdict(e) for e in case.events[:2049]],
        "warm_roles": warm_roles(case),
        "bounds": [asdict(e) for e in (case.warmup[0], case.warmup[-1])],
    }


def projection(store, model):
    """Offline readback requires neither Torch nor trained model construction."""
    member = ROUTES[model]
    row = store.get(f"inputs/{model}/projection")
    d = row["decision"]
    fields(
        d,
        namespace=store.namespace,
        role="recovery",
        member=list(member),
        schema="aai-admission-v1",
        design="AAI-A-1.0",
        code=admission._implementation(),
    )
    if store.namespace == "production":
        require(d == _decision(store, member, "recovery"), "changed recovery decision")
    return SimpleNamespace(
        model=model,
        dataset=member[0],
        seed=member[-1],
        role="recovery",
        namespace=store.namespace,
        decision=d,
        key=digest(d),
        catalog=tuple(row["catalog"]),
        nodes=row["nodes"],
        warmup=tuple(map(_event, row["bounds"])),
        warm_roles=row["warm_roles"],
        events=tuple(map(_event, row["events"])),
        config=row["config"],
        initial=row["initial"],
    )


def install(store, model):
    """Restore the signed immutable decision without a second evaluation ledger scan."""
    from .. import operators
    from ..operators import codec
    from ..operators.fingerprints import set_rng

    case = projection(store, model)
    blob = store.get(f"inputs/{model}/warm", binary=True)
    operators.configure_cpu()
    d = case.decision
    require(
        sha256(blob).hexdigest() == case.initial
        and d["runtime"] == admission._current(),
        "installation class",
    )
    saved = operators._load(blob)
    state = codec.decode(saved["state"])
    op = operators._build(
        case.model, case.dataset, case.seed, case.config, state["weights"]
    )
    op.import_temporal(state["temporal"])
    set_rng(state["rng"], "cpu")
    case.op = operators.Frozen(op, case.dataset, state["bindings"])
    require(
        case.op.state_hash() == d["initial_state"]
        and case.op.weights_hash == d["weights"]
        and case.op.identity() == d["live"]["initial"] == saved["pin"]
        and case.op.nodes == case.nodes
        and case.op._context == saved["context"],
        "ready S0",
    )
    # The full warm sequence is already in the validated temporal installation.
    # Retain exactly that immutable order. Never rebuild it by replay.
    proof = {
        k: v
        for k, v in d.items()
        if k
        not in {"schema", "design", "namespace", "register", "role", "member", "code"}
    }
    installed = admission._issue(
        store.namespace,
        "recovery",
        ROUTES[model],
        case.op,
        case.events,
        tuple(case.op.events.values()),
        case.catalog,
        proof,
        read_design(),
    )
    require(installed.key == case.key, "changed decision context")
    return admission.verify_case(installed)


def schedules(case):
    study = read_design()
    items = [
        workload.build(case, r["schedule"], study)
        for r in study.recovery
        if r["model"] == case.model
    ]
    for i in (0, 2):
        workload.check_common(*items[i : i + 2])
    return items


def prepare(store, model):
    if store.namespace == "production":
        require(
            store.branch == "primary" and store.has("assessment"),
            "diagnostic assessment required",
        )
        from ..fleet.preparation import compute

        return compute(
            store.root, lambda: _prepare(store, model), role="recovery", sizing=True
        )
    return _prepare(store, model)


def _prepare(store, model):
    from . import service

    with store.writer(model), store.cost("preparation/" + model):
        member = ROUTES[model]
        clock = store.clock()
        key = f"inputs/{model}/projection"
        if store.has(key):
            case = install(store, model)
        else:
            case = (
                admission.generated(model, member[0], role="recovery")
                if store.namespace == "development"
                else admission.consume(
                    store.root, _decision(store, member, "recovery"), "recovery"
                )
            )
            store.put(key, _materialize(store, case))
        require(case.decision.get("clock") == clock, "clock or admission")
        inputs = schedules(case)
        sizing = store.once(f"inputs/{model}/sizing", lambda: service.size(inputs))
        manifest = {
            "decision": case.key,
            "sizing": digest(sizing),
            "clock": clock,
            "keys": {w.schedule: w.key for w in inputs},
            "pool_bytes": sizing["pool_bytes"],
        }
        require(
            store.clock() == clock
            and manifest["pool_bytes"] == 2 * sizing["d_bytes"] > 0,
            "pool not fixed or expired",
        )
        saved = store.once(f"inputs/{model}/ready", lambda: manifest)
        require(saved == manifest, "conflicting prepared inputs")
        return manifest


def _ready_records(store, case):
    model = case.model
    sizing = store.get(f"inputs/{model}/sizing")
    manifest = store.get(f"inputs/{model}/ready")
    fields(
        manifest,
        decision=case.key,
        sizing=digest(sizing),
        clock=case.decision.get("clock"),
        pool_bytes=2 * sizing["d_bytes"],
    )
    require(sizing["pool_bytes"] == manifest["pool_bytes"] > 0, "invalid sizing")
    return manifest, sizing


def ready(store, case):
    return _ready_records(store, case)[0]


def validate_prepared(store, case):
    """Check all schedule and sizing operands before import and again at release."""
    from . import service

    manifest, sizing = _ready_records(store, case)
    calendars = schedules(case)
    require(
        service.verify_size(calendars, sizing) == manifest["pool_bytes"]
        and {w.schedule: w.key for w in calendars} == manifest["keys"],
        "sizing or schedule coverage",
    )
    return manifest
