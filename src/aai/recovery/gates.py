"""A completed assessment precedes comparative release. Preparation needs no timing release."""

from time import time_ns

from .. import publication
from ..campaign import limit
from ..design import read_design, require
from ..lineage import digest, fields, pins
from ..plan import plan
from ..sealed import open_case
from . import host, inputs


def _controls(store, model):
    from ..fleet import continuation

    member = inputs.ROUTES[model]
    recovery = inputs.projection(store, model)
    diagnosis = inputs._decision(store, member, "diagnosis")
    fields(diagnosis, role="diagnosis")
    require(
        diagnosis | {"role": "recovery"} == recovery.decision,
        "diagnostic lineage differs",
    )
    w = continuation.reader(
        store.root,
        read_design(),
        open_case(store.root, member),
        store.journal,
        readonly=True,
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
    import fcntl

    from ..fleet import continuation

    with (
        (store.root / "evidence/import.lock").open("a") as source_lock,
        store.writer("assessment"),
        store.cost("diagnostic assessment"),
    ):
        fcntl.flock(source_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(
            not (store.root / "evidence/pending-import.json").exists(),
            "unfinished source import",
        )
        require(
            not (store.root / "evidence/pending-refresh.json").exists(),
            "unfinished member refresh",
        )
        history = publication.fingerprints(publication.history_files(store.root))
        require(
            store.once("history", lambda: history) == history,
            "changed historical edition",
        )
        clock = store.clock()
        study = read_design()
        units = plan(study)
        folder = store.base / "assessment-tables"
        from ..assessment import approved

        readers = approved(store.root, clock)
        evidence = {}
        status = publication.reduce_store(
            study,
            units,
            store.root,
            False,
            folder,
            assessment=evidence,
            readers=readers,
        )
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
            **evidence,
            "controls": controls,
            "status": status,
            "clock": clock,
            "edition": json.loads((folder / "edition.json").read_bytes()),
        }
        require(
            report["edition"]["history"] == history,
            "historical edition changed during assessment",
        )
        continuation.verification(store.root, report, original=True)
        if readers is not None:
            require(
                readers == approved(store.root, clock),
                "changed assessment authority or ledger",
            )
        store.put("assessment", report)
        return digest(report)


def qualify(store, cpus, model=None):
    if store.namespace == "production" and store.branch == "primary":
        from ..fleet.deadline import guarded, preparation

        return guarded(lambda: _qualify(store, cpus, model), *preparation(store.root))
    if store.branch == "independent":
        from .independent import supervise_setup

        return supervise_setup(store, lambda proof: _qualify(store, cpus, model, proof))
    return _qualify(store, cpus, model)


def _qualify(store, cpus, model, proof=None):
    store.clock()
    generated = store.namespace == "development"
    # Inject equal readings only for exercising the development harness.
    pairs = [(100, 100)] * 15 if generated else None
    with store.writer("qualification"), store.cost("qualification"):
        require(model in inputs.ROUTES, "qualification model")
        trace = None
        if store.branch == "independent":
            from . import detached
            from .independent import _restored_trace, authorize

            require(
                model == "M2" and proof == store.get("isolation"),
                "restored qualification",
            )
            if detached.single(store.clock()):
                trace = _restored_trace(store)
                started = time_ns()
            else:
                authorize(store)
        q = host.qualify(
            store.root,
            store.namespace,
            cpus,
            readings=pairs,
            model=model,
            branch=store.branch,
        )
        if proof is not None:
            require(
                authorize(store) == digest(proof),
                "changed isolation during qualification",
            )
        if trace is not None:
            store.put(
                "trace-qualification/" + q["stratum"],
                {"trace": trace, "qualification": _identity(q), "started_ns": started},
            )
        store.put("qualifications/" + q["stratum"], q)
    return q["stratum"]


def preflight(store, model, stratum):
    """The idle observation precedes a release and has no execution grant."""

    def inspect(proof=None):
        if proof is not None:
            from .independent import authorize

            require(
                model == "M2" and authorize(store) == digest(proof),
                "restored preflight",
            )
        q = qualification(store, model, stratum)
        with host.reserve(store.root, q) as reservation:
            record = reservation.preflight()
            if proof is not None:
                require(
                    authorize(store) == digest(proof),
                    "changed isolation during preflight",
                )
            store.put("preflight/" + reservation.token, record)
        return {"stratum": stratum, "health": record["health"]}

    if store.branch == "independent":
        from .independent import supervise_setup

        return supervise_setup(store, inspect)
    return inspect()


def _select(store, kind, model, key):
    # The short form exists solely for a single-route development fixture.
    if key is None:
        require(
            store.namespace == "development", "explicit " + kind + " identity required"
        )
        found = []
        for path in (store.base / kind).iterdir():
            row = store.get(kind + "/" + path.name)
            if row.get("scope", row)["model"] == model:
                found.append(path.name)
        require(len(found) == 1, "ambiguous or missing " + kind)
        key = found[0]
    pins(key)
    return key


def qualification(store, model, stratum):
    key = _select(store, "qualifications", model, stratum)
    q = store.get("qualifications/" + key)
    fields(q, model=model, branch=store.branch)
    require(
        host.verify(store.root, q, store.namespace) == key, "qualification identity"
    )
    return q


def _identity(q):
    # Transport reauthenticates the envelope under each host's own key.
    return digest({k: v for k, v in q.items() if k != "signature"})


def _deployment(runtime, context):
    fields(
        context,
        platform=runtime["platform"],
        python=runtime["python"],
        device=runtime["device"],
        threads=runtime["cpu_threads"],
    )
    for package, version in context["runtime"].items():
        require(runtime[package.replace("-", "_")] == version, "host numerical class")


def placement(store, scope, slot):
    """Authenticate affinity before assigning even a new generation of a release."""
    q = qualification(store, scope["model"], scope["stratum"])
    fields(
        scope, qualification=_identity(q), host=q["context"]["boot"], clock=q["clock"]
    )
    fields(slot, boot=scope["host"], stratum=scope["stratum"], runtime=scope["runtime"])
    affinity = q["context"]["affinity"]
    require(
        type(slot["cpu"]) is int and affinity == [slot["cpu"]],
        "different qualified CPU",
    )
    if "affinity" in scope:
        fields(scope, affinity=affinity)


def review_inputs(store, model, *, stratum=None):
    """Describe the exact scope a separate capacity and scientific decision must cover."""
    from ..fleet import continuation

    isolation = None
    trace = None
    if store.branch == "independent":
        from .independent import _restored_trace, authorize

        require(model == "M2", "exercise model")
        isolation = authorize(store)
        trace = _restored_trace(store)
    case = inputs.projection(store, model)
    manifest = inputs.validate_prepared(store, case)
    evidence = None
    if store.namespace == "production":
        assessment = store.get("assessment")
        fields(assessment, clock=case.decision["clock"])
        continuation.verification(store.root, assessment, original=True)
        controls = _controls(store, model)
        require(
            all(assessment["controls"].get(k) == v for k, v in controls.items()),
            "assessment controls changed",
        )
        evidence = digest(assessment)
    q = qualification(store, model, stratum)
    require(q["clock"] == manifest["clock"], "qualification clock")
    if isolation:
        from . import detached

        if detached.single(q["clock"]):
            detached.runtime(store, digest(case.decision["runtime"]))
            row = store.get("trace-qualification/" + q["stratum"])
            fields(row, trace=trace, qualification=_identity(q))
            require(
                store.get("trace-completion")["durable_ns"]
                <= row["started_ns"]
                <= time_ns()
                and q["context"]["boot"] == host._boot(),
                "qualification predates trace or uses a different boot",
            )
    _deployment(case.decision["runtime"], q["context"])
    from ..fleet.authority import PROFILE

    delegated = (
        store.branch == "primary" and (q["clock"] or {}).get("profile") == PROFILE
    )
    return {
        **({"affinity": q["context"]["affinity"]} if delegated else {}),
        "case": case.key,
        "preparation": digest(manifest),
        "assessment": evidence,
        "isolation": isolation,
        **(
            {"publication": store.get("restored")["inventory"]["publication"]}
            if isolation
            else {}
        ),
        "trace": trace,
        "model": model,
        "stratum": q["stratum"],
        "host": q["context"]["boot"],
        "runtime": digest(case.decision["runtime"]),
        "namespace": store.namespace,
        "qualification": _identity(q),
        "branch": store.branch,
        "clock": manifest["clock"],
        "version": store.version,
    }


def _decision(store, scope, decision, at, *, live):
    if decision is None:
        require(store.namespace == "development", "external approval required")
        return None
    from ..fleet import budget

    return budget.verify(store.root, scope, decision, at, live=live)


def release(store, model, *, stratum=None, decision=None):
    """Pin scientific and host authority. Only a separate grant permits a block."""
    if store.branch == "independent":
        from .independent import supervise_setup

        return supervise_setup(
            store, lambda proof: _issue_release(store, model, stratum, decision, proof)
        )
    return _issue_release(store, model, stratum, decision)


def _issue_release(store, model, stratum, decision, proof=None):
    with store.writer("release/" + model):
        store.clock()
        scope = review_inputs(store, model, stratum=stratum)
        at = time_ns()
        approval = _decision(store, scope, decision, at, live=False)
        if approval is not None:
            fields(approval, purpose="release")
            if "affinity" in scope:
                from ..fleet import policy

                _, cap = policy.current(store.root / "fleet", scope["clock"], at)
                fields(approval, evidence=digest(cap))
                policy.release_placement(cap, scope, at)
        record = {"scope": scope, "at": at, "decision": decision}
        key = digest(record)
        if proof is not None:
            from ..fleet.deadline import writes_before
            from .independent import authorize

            with writes_before(approval["expires_ns"]):
                require(
                    scope["isolation"] == authorize(store) == digest(proof),
                    "changed release isolation",
                )
                store.put("releases/" + key, record)
        else:
            store.put("releases/" + key, record)
        return key


def _release(store, key):
    pins(key)
    record = store.get("releases/" + key)
    require(digest(record) == key, "foreign release")
    return record


def check(store, case, manifest, *, active=False, release=None):
    """Authenticate the fixed release at its issue time, even on a later reader."""
    from ..fleet import continuation

    model = case.model
    seal = _select(store, "releases", model, release)
    record = _release(store, seal)
    scope = record["scope"]
    q = qualification(store, model, scope["stratum"])
    fields(
        scope,
        model=model,
        case=case.key,
        preparation=digest(manifest),
        version=store.version,
        branch=store.branch,
        namespace=store.namespace,
        clock=manifest["clock"],
        host=q["context"]["boot"],
        runtime=digest(case.decision["runtime"]),
        qualification=_identity(q),
    )
    fields(q, clock=scope["clock"])
    _decision(store, scope, record["decision"], record["at"], live=False)
    if store.namespace == "production":
        require(
            scope["assessment"] == digest(store.get("assessment")), "missing assessment"
        )
        continuation.verification(store.root, store.get("assessment"), original=False)
        if active:
            require(scope["clock"] == store.clock(), "clock mismatch")
            if store.branch == "independent":
                from .independent import authorize

                require(
                    model == "M2"
                    and scope["isolation"] == authorize(store)
                    and scope["trace"] == digest(store.get("trace")),
                    "exercise isolation",
                )
    else:
        require(scope["assessment"] is None, "namespace")
    return q, seal


def residual(at, deadline, remaining, reserve):
    require(
        set(remaining) == {"expected", "slower_host", "lost_worker"}
        and all(type(n) is int and n > 0 for n in remaining.values())
        and type(reserve) is int
        and reserve > 0
        and at + max(remaining.values()) <= deadline
        and at + reserve < deadline,
        "insufficient residual budget",
    )


def grant(store, key, seal, decision, at, *, live):
    """Price the complete matched block once and retain the exact progress cut."""
    if decision is None and store.namespace == "development":
        return {
            "release": seal,
            "block": key,
            "at": at,
            "decision": None,
            "development": True,
            "deadline_ns": at + 300_000_000_000,
            "reserve_ns": 1_000_000_000,
        }
    record = _release(store, seal)
    require(at >= record["at"], "grant before release")
    scope = record["scope"]
    proof = _decision(store, scope, decision, at, live=live)
    deadline = limit(scope["clock"])
    if store.branch == "primary":
        from ..fleet.graph import compile_plan, reason

        fields(proof, purpose="wave")
        cut = proof["cut"]
        require(
            key not in cut["done"] and cut["assessment"] == scope["assessment"],
            "unassessed or already complete",
        )
        task = compile_plan()[key]
        windows = [
            slot["until_ns"]
            for name, slot in proof["slots"].items()
            if proof["wave"].get(name, {}).get("key") == key
            and proof["scopes"].get(name) == scope
            and slot["boot"] == scope["host"]
            and slot["runtime"] == scope["runtime"]
            and slot.get("releases", {}).get(task["member"]) == seal
            and slot.get("stratum") == scope["stratum"]
            and cut["running"].get(key, name) == name
            and not reason(task, slot, at)
        ]
        require(len(windows) == 1, "no compatible approved host")
        deadline = min(
            deadline, next(v["stop"] for v in proof["wave"].values() if v["key"] == key)
        )
    else:
        isolation = store.get("isolation")
        fields(scope, branch="independent", model="M2", namespace=store.namespace)
        if live:
            fields(scope, clock=store.clock(), host=host._boot(), version=store.version)
        require(
            key == "R08/1"
            and digest(isolation) == scope["isolation"]
            and proof["overheads"]["independent"]["pending"] > 0,
            "physical recovery unbudgeted",
        )
        fields(proof, purpose="independent")
        from . import detached

        if detached.single(scope["clock"]):
            fields(proof, release=seal)
        require(
            proof["cut"]["assessment"] == scope["assessment"],
            "changed independent assessment",
        )
        from ..fleet.budget import independent_window

        _, close = independent_window(proof, isolation)
        windows = [close]
    if "bounded" in proof:
        require(key in proof["bounded"]["keys"], "unapproved initial observation")
        deadline = min(deadline, proof["bounded"]["stop_ns"])
    elif store.branch == "primary":
        residual(
            at,
            limit(scope["clock"]),
            proof["remaining_ns"],
            proof["reserve_ns"],
        )
    deadline = min(deadline, min(windows))
    require(at + proof["reserve_ns"] < deadline, "host closing")
    return {
        "release": seal,
        "block": key,
        "at": at,
        "decision": decision,
        "cut": proof["cut_id"],
        "deadline_ns": deadline,
        "reserve_ns": proof["reserve_ns"],
        "approval": digest(proof),
    }
