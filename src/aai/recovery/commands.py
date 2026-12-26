"""One cohort key per exclusive reservation. No timing resumes inside a block."""

import secrets
from collections import Counter
from pathlib import Path
from time import monotonic_ns, time_ns

from ..design import require
from ..lineage import digest, fields
from . import gates, host, inputs, service, workload
from .store import INVALID, Store


def batches():
    return workload.blocks() | {
        k: (s,) for k, s in workload.plan().items() if not s.block
    }


def _scope(store, slots, active=False):
    model = slots[0].model
    case = inputs.projection(store, model)
    manifest = inputs.ready(store, case)
    q, seal = gates.check(store, case, manifest, active=active)
    w = workload.build(case, slots[0].schedule)
    require(manifest["keys"][w.schedule] == w.key, "unmatched workload")
    return w, manifest["pool_bytes"], q, seal


def _check_time(w, at):
    if w.case.namespace == "production":
        clock = w.case.decision["clock"]
        require(
            clock["start_ns"] <= at < clock["deadline_ns"],
            "attempt outside elapsed budget",
        )


def _reference(store, w):
    key = "references/" + w.schedule
    with store.writer(key):
        if not store.has(key):
            with store.cost(key):
                installed = inputs.install(store, w.case.model)
                actual = workload.build(installed, w.schedule)
                require(actual.key == w.key, "changed cold inputs")
                source = service.reference(actual)
                store.clock()
                store.put(key, source)
        require(store.has(key), "missing reference")


def child(request):
    """Private launcher entry. The signed, single-use ticket fixes every operand."""
    start = monotonic_ns()
    store = Store(
        Path(request["root"]), request["namespace"], exercise=request["exercise"]
    )
    prefix = request["path"]
    ticket = store.get(prefix + "/ticket")
    host.check_ticket(store.root, ticket)
    slot = workload.plan()[ticket["slot"]]
    require(
        ticket["attempt"] == request["attempt"] and ticket["slot"] == request["slot"],
        "slot ticket",
    )
    store.put(prefix + "/started", {"at": time_ns(), "ticket": digest(ticket)})
    case = inputs.install(store, slot.model)
    manifest = inputs.ready(store, case)
    q, seal = gates.check(store, case, manifest, active=True)
    w = workload.build(case, slot.schedule)
    budget = manifest["pool_bytes"]
    fields(
        ticket, workload=w.key, release=seal, stratum=q["stratum"], pool_bytes=budget
    )
    require(w.key == manifest["keys"][w.schedule], "unprepared child")
    installation = monotonic_ns() - start
    if slot.audit:
        measured = host.measure(w, slot.policy, budget, profile=slot.role == "profile")
        result = measured.pop("result")
    else:
        result = service.comparison(w, slot.role)
        measured = {}
    store.put(
        prefix + "/answers", {"ticket": digest(ticket), "result": result, **measured}
    )
    if slot.audit:
        identity = {
            "ticket": digest(ticket),
            "key": slot.audit,
            "attempt": secrets.token_hex(16),
        }
        store.put(prefix + "/obligation", identity)
        begin = monotonic_ns()
        private = service.run(w, slot.policy, budget, audit=True)
        elapsed = monotonic_ns() - begin
        store.put(
            prefix + "/audit",
            {"identity": identity, "result": private, "elapsed_ns": elapsed},
        )
        # A bad numerical or structural result must be known before any
        # disturbance replacement. Verification time lies outside service.
        service.verify(
            w,
            slot.policy,
            budget,
            result,
            private,
            store.get("references/" + slot.schedule),
        )
    else:
        service.verify_comparison(w, slot.role, result)
    store.clock()
    return {
        "ticket": digest(ticket),
        "installation_ns": installation,
        "completed_ns": time_ns(),
    }


def _locations(store, key):
    path = store.base / "attempts" / key
    if not path.exists():
        return []
    found = sorted(p.name for p in path.iterdir() if p.is_dir())
    require(
        len(found) <= 3 and found == [str(i) for i in range(len(found))],
        "unexpected block attempts",
    )
    return [f"attempts/{key}/{i}" for i in range(len(found))]


def _bracket(store, path, q):
    begin = store.get(path + "/begin")
    end = store.get(path + "/end")
    fields(end, begin=digest(begin))
    return host.check(q, begin["pre"], end["post"]), begin, end


def _run(store, key, slots, scope, reservation):
    w, budget, q, seal = scope
    prior = _locations(store, key)
    if prior:
        # Never resume a partial timing or treat an intrinsic failure as a retry.
        last = prior[-1]
        decision, _, end = _bracket(store, last, q)
        if (
            decision["valid"]
            or end["intrinsic"]
            or len(prior) == 3
            or not slots[0].block
        ):
            return False
    path = f"attempts/{key}/{len(prior)}"
    before = reservation.pre()
    block_id = secrets.token_hex(16)
    begin = {
        "pre": before,
        "order": [s.key for s in slots],
        "block_id": block_id,
        "workload": w.key,
        "release": seal,
        "at": time_ns(),
    }
    store.put(path + "/begin", begin)
    receipts = []
    intrinsic = False
    for pos, slot in enumerate(slots, 1):
        store.clock()
        prefix = path + f"/{pos}"
        attempt = secrets.token_hex(16)
        ticket = {
            "slot": slot.key,
            "configuration": slot.configuration,
            "position": slot.position,
            "attempt": attempt,
            "block_id": block_id,
            "at": time_ns(),
            "pool_bytes": budget,
            "workload": w.key,
            "release": seal,
            "stratum": q["stratum"],
            "reservation": reservation.token,
        }
        store.put(prefix + "/ticket", ticket)
        request = {
            "root": str(store.root),
            "namespace": store.namespace,
            "exercise": store.branch == "independent",
            "slot": slot.key,
            "path": prefix,
            "attempt": attempt,
        }
        try:
            receipt = reservation.launch(request)
            fields(receipt, ticket=digest(ticket), stratum=q["stratum"])
        except INVALID as exc:
            intrinsic = intrinsic or not getattr(exc, "external", False)
            receipt = {
                "ticket": digest(ticket),
                "failure": type(exc).__name__,
                "detail": str(exc),
                "launch": getattr(exc, "launch", None),
            }
        store.put(prefix + "/receipt", receipt)
        receipts.append(digest(receipt))
    after = reservation.post()
    decision = reservation.check(before, after)
    store.clock()
    store.put(
        path + "/end",
        {
            "begin": digest(begin),
            "post": after,
            "at": time_ns(),
            "receipts": receipts,
            "intrinsic": intrinsic,
        },
    )
    return bool(
        slots[0].block and not decision["valid"] and not intrinsic and len(prior) < 2
    )


def execute(store, key):
    slots = batches()[key]
    require(store.branch == "primary" or key == "R08/1", "exercise scope")
    with store.writer(key), store.cost(key):
        with host.shared(store.root):
            scope = _scope(store, slots, True)
            if slots[0].audit:
                _reference(store, scope[0])
        while True:
            with host.reserve(store.root, scope[2]) as reservation:
                again = _run(store, key, slots, scope, reservation)
            if not again:
                break


def _semantic(result):
    return digest(
        [result[k] for k in ("config", "initial", "groups", "counts", "terminal")]
    )


def _answers(store, w, slot, budget, prefix, ticket, row, source):
    evidence = store.get(prefix + "/answers")
    fields(evidence, ticket=digest(ticket))
    measured = evidence["result"]
    if not slot.audit:
        status = service.verify_comparison(w, slot.role, measured)
        row.update(served=measured["served"], verified=measured["served"])
        if status == "unsupported":
            row.update(status="unsupported", reason=measured["reason"], eligible=False)
        return
    timing = evidence["timing"]
    row["served"] = measured["counts"]["queries"]
    row["timing"] = timing
    require(
        measured["mode"] == slot.role
        and all(
            type(timing[k]) is int and timing[k] >= 0
            for k in ("service_ns", "cpu_ns", "peak_rss_bytes")
        ),
        "measurement scope",
    )
    row["service_ns"] = timing["service_ns"]
    row["audit_attempted"] = store.has(prefix + "/obligation")
    identity = store.get(prefix + "/obligation")
    fields(identity, key=slot.audit, ticket=digest(ticket))
    audit = store.get(prefix + "/audit")
    fields(audit, identity=identity)
    counters = service.verify(w, slot.policy, budget, measured, audit["result"], source)
    require(
        measured["initial"] == w.case.decision["live"]["initial"],
        "foreign initial state",
    )
    row.update(
        audit=True,
        audit_id=identity["attempt"],
        verified=counters["queries"],
        counts=counters,
        semantic=_semantic(measured),
        audit_ns=audit["elapsed_ns"],
    )
    if slot.role == "profile":
        row["profile"] = measured["profile"]


def _failure(row, reason):
    row.update(status="failed", reason=reason, eligible=False)


def _records(store, key, slots, cache):
    paths = _locations(store, key)
    if not paths:
        return
    scope_error = None
    try:
        model = slots[0].model
        if model not in cache:
            case = inputs.projection(store, model)
            manifest = inputs.ready(store, case)
            q, seal = gates.check(store, case, manifest)
            calendars = inputs.schedules(case)
            pool = service.verify_size(calendars, store.get(f"inputs/{model}/sizing"))
            require(
                manifest["keys"] == {w.schedule: w.key for w in calendars},
                "calendar lineage",
            )
            cache[model] = ({w.schedule: w for w in calendars}, pool, q, seal)
        calendars, budget, q, seal = cache[model]
        w = calendars[slots[0].schedule]
        schedule = workload.metadata(w)
        if slots[0].audit:
            source = store.get("references/" + w.schedule)
        else:
            source = None
    except INVALID as exc:
        scope_error = "input_or_release_" + type(exc).__name__

    for number, path in enumerate(paths):
        block_error = scope_error
        disturbed = False
        if not block_error:
            try:
                decision, begin, end = _bracket(store, path, q)
                fields(
                    begin, workload=w.key, release=seal, order=[s.key for s in slots]
                )
                _check_time(w, begin["at"])
                _check_time(w, end["at"])
                require(
                    len(end["receipts"]) == len(slots) and begin["at"] <= end["at"],
                    "block coverage",
                )
                require(
                    {p.name for p in (store.base / path).iterdir() if p.is_dir()}
                    == {str(i + 1) for i in range(len(slots))},
                    "slot inventory",
                )
                if not decision["valid"]:
                    disturbed = not end["intrinsic"]
                    block_error = "external_" + "_".join(decision["reasons"])
            except INVALID as exc:
                block_error = "unclosed_or_invalid_block_" + type(exc).__name__
        rows = []
        last = 0
        for pos, slot in enumerate(slots, 1):
            prefix = path + f"/{pos}"
            if not store.has(prefix + "/ticket") and not (store.base / prefix).exists():
                continue
            row = {
                "slot": slot.key,
                "attempt": digest(prefix),
                "block_id": digest(path),
                "block_attempt": number,
                "attempted_position": slot.position,
                "actual_position": None,
                "block_valid": not block_error,
                "eligible": False,
                "status": "interrupted",
                "reason": block_error,
                "served": 0,
                "offered": 0,
                "verified": 0,
                "audit": False,
                "disturbed": disturbed,
            }
            rows.append(row)
            if scope_error:
                continue
            row.update(
                workload=w.key,
                stratum=q["stratum"],
                pool_bytes=budget,
                calendar=schedule,
                gaps=schedule["gaps"],
                ticks_per_second=w.ticks_per_second,
                offered=schedule["queries"] if slot.role != "native" else 0,
            )
            try:
                ticket = store.get(prefix + "/ticket")
                row.update(attempt=ticket["attempt"], block_id=ticket["block_id"])
                fields(
                    ticket,
                    slot=slot.key,
                    position=slot.position,
                    configuration=slot.configuration,
                    workload=w.key,
                    stratum=q["stratum"],
                    pool_bytes=budget,
                    release=seal,
                )
                _check_time(w, ticket["at"])
                receipt = store.get(prefix + "/receipt")
                fields(receipt, ticket=digest(ticket))
                if not block_error or disturbed:
                    fields(
                        ticket,
                        block_id=begin["block_id"],
                        reservation=begin["pre"]["reservation"],
                    )
                    require(
                        end["receipts"][pos - 1] == digest(receipt)
                        and max(last, begin["at"]) <= ticket["at"] <= end["at"],
                        "attempt order",
                    )
                launch = receipt["launch"]
                if launch:
                    fields(launch, reservation=ticket["reservation"])
                    row.update(
                        actual_position=slot.position,
                        launch=launch,
                        served=launch["served"],
                    )
                row["audit_attempted"] = store.has(prefix + "/obligation")
                if "failure" in receipt:
                    _failure(
                        row,
                        "timeout"
                        if launch and launch["timeout"]
                        else "worker_" + receipt["failure"],
                    )
                    continue
                last = receipt["completed_ns"]
                _check_time(w, last)
                require(
                    ticket["at"] <= last
                    and launch["returncode"] == 0
                    and launch["elapsed_ns"] > 0,
                    "launch evidence",
                )
                fields(launch, context=q["context"])
                fields(receipt, stratum=q["stratum"])
                fields(store.get(prefix + "/started"), ticket=digest(ticket))
                row.update(
                    status="complete",
                    eligible=not block_error,
                    installation_ns=receipt["installation_ns"],
                )
                _answers(store, w, slot, budget, prefix, ticket, row, source)
                if slot.audit:
                    require(
                        row["timing"]["synchronized"] is True
                        and row["served"] == launch["served"]
                        and row["service_ns"] <= launch["elapsed_ns"],
                        "resource support",
                    )
            except INVALID as exc:
                row.update(verified=0, audit=False)
                _failure(
                    row,
                    (
                        "missing_audit"
                        if str(exc.filename).endswith(("/audit", "/obligation"))
                        else "missing_operand"
                    )
                    if isinstance(exc, FileNotFoundError)
                    else "invalid_" + type(exc).__name__,
                )
        if len(rows) != len(slots):
            for row in rows:
                row.update(
                    block_valid=False,
                    eligible=False,
                    reason=row["reason"] or "incomplete_block",
                )
        yield from rows


def verify(store, key=None):
    """Authenticate private attempts again, including failed and superseded blocks."""
    registry = batches()
    plan = workload.plan()
    keys = list(registry) if key is None else [key]
    if key and registry[key][0].role == "profile":
        keys = [
            k
            for k in registry
            if k.startswith(registry[key][0].schedule + "/") and registry[k][0].block
        ] + keys
    rows = []
    cache = {}
    for name in keys:
        rows.extend(_records(store, name, registry[name], cache))

    duplicates = Counter(row["attempt"] for row in rows)
    audits = Counter(row["audit_id"] for row in rows if row.get("audit_id"))
    for row in rows:
        if duplicates[row["attempt"]] != 1 or audits[row.get("audit_id")] > 1:
            _failure(row, "duplicate_attempt_or_audit")
            row["attempt"] = digest([row["slot"], row["attempt"], row["block_attempt"]])
    for row in rows:
        slot = plan[row["slot"]]
        if slot.role == "profile" and row["eligible"]:
            row["profile_of"] = next(
                (
                    r["attempt"]
                    for r in rows
                    if r["eligible"]
                    and plan[r["slot"]].role == "minimal"
                    and r["workload"] == row["workload"]
                    and r["stratum"] == row["stratum"]
                    and r["semantic"] == row["semantic"]
                ),
                None,
            )
            if not row["profile_of"]:
                _failure(row, "different_minimal_path")
    return [
        r for r in rows if key is None or (plan[r["slot"]].block or r["slot"]) == key
    ]
