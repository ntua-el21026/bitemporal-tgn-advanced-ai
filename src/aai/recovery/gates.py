"""A completed assessment precedes comparative release. Preparation needs no timing release."""

from time import time_ns

from .. import publication
from ..design import read_design, require
from ..lineage import digest, fields
from ..plan import plan
from ..sealed import open_case
from ..worker import Worker
from . import host, inputs, service


def _controls(store, model):
    member = inputs.ROUTES[model]
    recovery = inputs.projection(store, model)
    diagnosis = inputs._decision(store, member, "diagnosis")
    fields(diagnosis, role="diagnosis")
    require(
        diagnosis | {"role": "recovery"} == recovery.decision,
        "diagnostic lineage differs",
    )
    w = Worker(
        read_design(), open_case(store.root, member), store.journal, readonly=True
    )
    prefix = "/".join(map(str, member))
    units = [
        u for u in w.units.values() if u.member == prefix and u.family == "controls"
    ]
    require({u.regime for u in units} == {"no_delay", "tie_only"}, "missing controls")
    return {u.key: w.read(u).seal for u in units}


def assess(store):
    """Issue a single signed accounting of all raw diagnostic obligations."""
    require(
        store.namespace == "production" and store.branch == "primary",
        "assessment scope",
    )
    with store.writer("assessment"), store.cost("diagnostic assessment"):
        clock = store.clock()
        study = read_design()
        units = plan(study)
        folder = store.base / "assessment-tables"
        status = publication.reduce_store(study, units, store.root, False, folder)
        require(
            status["verified"] == len(units)
            and status["withheld"] == 0
            and status["admitted"] == len(study.roster("diagnosis")),
            "incomplete diagnostic assessment",
        )
        import json

        tables = json.loads((folder / "estimates.json").read_bytes())["tables"]
        require(set(tables) == set(units), "missing diagnostic tables")
        controls = {
            k: t["seal"] for k, t in tables.items() if units[k].family == "controls"
        }
        require(store.clock() == clock, "expired diagnostic assessment")
        report = {
            "controls": controls,
            "status": status,
            "clock": clock,
            "edition": json.loads((folder / "edition.json").read_bytes()),
        }
        store.put("assessment", report)
        return digest(report)


def qualify(store, cpus, model=None):
    store.clock()
    generated = store.namespace == "development"
    # Inject equal readings only for exercising the development harness.
    pairs = [(100, 100)] * 15 if generated else None
    with store.writer("qualification"), store.cost("qualification"):
        q = host.qualify(store.root, store.namespace, cpus, readings=pairs)
        store.put("host" if model is None else "host-" + model, q)
    return q["stratum"]


def review_inputs(store, model):
    """Describe the exact scope a separate capacity and scientific decision must cover."""
    isolation = None
    if store.branch == "independent":
        from .independent import authorize

        require(model == "M2", "exercise model")
        isolation = authorize(store)
    case = inputs.projection(store, model)
    manifest = inputs.ready(store, case)
    calendars = inputs.schedules(case)
    sizing = store.get(f"inputs/{model}/sizing")
    require(
        service.verify_size(calendars, sizing) == manifest["pool_bytes"]
        and {w.schedule: w.key for w in calendars} == manifest["keys"],
        "sizing or schedule coverage",
    )
    evidence = None
    if store.namespace == "production":
        assessment = store.get("assessment")
        fields(assessment, clock=case.decision["clock"])
        controls = _controls(store, model)
        require(
            all(assessment["controls"].get(k) == v for k, v in controls.items()),
            "assessment controls changed",
        )
        evidence = digest(assessment)
    q = store.get("host-" + model if store.has("host-" + model) else "host")
    stratum = host.verify(store.root, q, store.namespace)
    require(q["clock"] == manifest["clock"], "qualification clock")
    for package, version in q["context"]["runtime"].items():
        require(
            case.decision["runtime"][package.replace("-", "_")] == version,
            "host numerical class",
        )
    return {
        "case": case.key,
        "preparation": digest(manifest),
        "assessment": evidence,
        "isolation": isolation,
        "model": model,
        "stratum": stratum,
        "qualification": digest(q),
        "branch": store.branch,
        "clock": manifest["clock"],
        "version": store.version,
    }


def feasible(clearance, scope, at):
    """A signed decision comes from the independent execution authority."""
    fields(clearance, scope=scope, approved=True)
    limits = clearance["remaining_ns"]
    require(
        set(limits) == {"expected", "slower_host", "lost_worker"}
        and all(type(v) is int and v > 0 for v in limits.values())
        and all(
            type(clearance[k]) is str and len(clearance[k]) == 64
            for k in ("measurements", "plan")
        )
        and scope["clock"]["start_ns"] <= clearance["issued_ns"] <= at
        and at + max(limits.values()) <= scope["clock"]["deadline_ns"],
        "missing capacity evidence or insufficient elapsed budget",
    )


def release(store, model):
    """Validate a prior external decision. This function cannot grant approval."""
    with store.writer("release/" + model):
        store.clock()
        scope = review_inputs(store, model)
        record = {"scope": scope, "at": time_ns(), "clearance": None}
        if store.namespace == "production":
            decision = store.get("clearance/" + model)
            feasible(decision, scope, record["at"])
            record["clearance"] = digest(decision)
        store.put("released/" + model, record)
        return digest(record)


def check(store, case, manifest, *, active=False):
    model = case.model
    release_record = store.get("released/" + model)
    scope = release_record["scope"]
    q = store.get("host-" + model if store.has("host-" + model) else "host")
    fields(
        scope,
        model=model,
        case=case.key,
        preparation=digest(manifest),
        version=store.version,
        branch=store.branch,
        clock=manifest["clock"],
        qualification=digest(q),
        stratum=host.verify(store.root, q, store.namespace),
    )
    if store.namespace == "production":
        decision = store.get("clearance/" + model)
        require(
            scope["assessment"] == digest(store.get("assessment"))
            and release_record["clearance"] == digest(decision),
            "missing assessment or clearance",
        )
        feasible(decision, scope, time_ns() if active else release_record["at"])
        if active:
            require(scope["clock"] == store.clock(), "clock mismatch")
            if store.branch == "independent":
                from .independent import authorize

                require(
                    model == "M2" and scope["isolation"] == authorize(store),
                    "exercise isolation",
                )
    else:
        require(
            scope["assessment"] is None and release_record["clearance"] is None,
            "namespace",
        )
    return q, digest(release_record)
