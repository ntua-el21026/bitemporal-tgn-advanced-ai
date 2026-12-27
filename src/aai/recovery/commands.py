"""One cohort key per exclusive reservation. No timing resumes inside a block."""

import json
import secrets
from collections import Counter, OrderedDict
from pathlib import Path
from time import monotonic_ns, time_ns

from ..campaign import limit as clock_limit
from ..design import read_design, require
from ..lineage import digest, fields
from . import acceptance, gates, host, inputs, service, workload
from .store import INVALID, Store


def batches():
    return workload.blocks() | {
        k: (s,) for k, s in workload.plan().items() if not s.block
    }


def _scope(store, slots, active=False, *, release=None):
    model = slots[0].model
    case = inputs.projection(store, model)
    manifest = inputs.ready(store, case)
    q, seal = gates.check(store, case, manifest, active=active, release=release)
    w = workload.build(case, slots[0].schedule)
    require(manifest["keys"][w.schedule] == w.key, "unmatched workload")
    return w, manifest["pool_bytes"], q, seal


def _check_time(w, at):
    if w.case.namespace == "production":
        clock = w.case.decision["clock"]
        require(
            clock["start_ns"] <= at < clock_limit(clock),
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
                from .chunks import stream_to

                with stream_to(store, key):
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
    key = slot.block or slot.key
    begin = store.get(prefix.rsplit("/", 1)[0] + "/begin")
    fields(
        ticket,
        grant=digest(begin["grant"]),
        block_id=begin["block_id"],
        reservation=begin["pre"]["reservation"],
        release=begin["release"],
    )
    fields(begin["grant"], block=key, release=ticket["release"], at=begin["at"])
    fields(
        request,
        deadline_ns=begin["grant"]["deadline_ns"],
        reserve_ns=begin["grant"]["reserve_ns"],
    )
    require(time_ns() < host.cutoff(request), "expired block")
    require(
        not store.has(prefix.rsplit("/", 1)[0] + "/unclosed"), "reconciled interruption"
    )
    require(
        ticket["attempt"] == request["attempt"] and ticket["slot"] == request["slot"],
        "slot ticket",
    )
    store.put(prefix + "/started", {"at": time_ns(), "ticket": digest(ticket)})
    case = inputs.install(store, slot.model)
    manifest = inputs.ready(store, case)
    q, seal = gates.check(store, case, manifest, active=True, release=ticket["release"])
    w = workload.build(case, slot.schedule)
    budget = manifest["pool_bytes"]
    fields(
        ticket, workload=w.key, release=seal, stratum=q["stratum"], pool_bytes=budget
    )
    require(w.key == manifest["keys"][w.schedule], "unprepared child")
    installation = monotonic_ns() - start
    from .chunks import stream_to

    with stream_to(store, prefix + "/answers"):
        if slot.audit:
            measured = host.measure(
                w, slot.policy, budget, profile=slot.role == "profile"
            )
            result = measured.pop("result")
        else:
            result = service.comparison(w, slot.role)
            measured = {}
    answers = {"ticket": digest(ticket), "result": result, **measured}
    store.put(prefix + "/answers", answers)
    artifacts = {"answers": digest(answers)}
    if slot.audit:
        identity = {
            "ticket": digest(ticket),
            "key": slot.audit,
            "attempt": secrets.token_hex(16),
        }
        store.put(prefix + "/obligation", identity)
        begin = monotonic_ns()
        with stream_to(store, prefix + "/audit"):
            private = service.run(w, slot.policy, budget, audit=True)
        elapsed = monotonic_ns() - begin
        audited = {"identity": identity, "result": private, "elapsed_ns": elapsed}
        store.put(prefix + "/audit", audited)
        artifacts.update(audit=digest(audited), obligation=digest(identity))
        # A bad numerical or structural result must be known before any
        # disturbance replacement. Verification time lies outside service.
        service.verify(
            w,
            slot.policy,
            budget,
            store.get(prefix + "/answers")["result"],
            store.get(prefix + "/audit")["result"],
            store.get("references/" + slot.schedule),
        )
    else:
        service.verify_comparison(
            w, slot.role, store.get(prefix + "/answers")["result"]
        )
    store.clock()
    return {
        "ticket": digest(ticket),
        "artifacts": artifacts,
        "installation_ns": installation,
        "completed_ns": time_ns(),
    }


def _locations(store, key, *, committed=()):
    path = store.base / "attempts" / key
    names = {p.name for p in path.iterdir() if p.is_dir()} if path.exists() else set()
    found = sorted(names | {str(i) for i in committed})
    require(
        len(found) <= 3 and found == [str(i) for i in range(len(found))],
        "unexpected block attempts",
    )
    return [f"attempts/{key}/{i}" for i in range(len(found))]


def _bracket(store, path, q):
    begin = store.get(path + "/begin")
    require(not store.has(path + "/unclosed"), "reconciled interruption")
    end = store.get(path + "/end")
    fields(end, begin=digest(begin))
    return host.check(q, begin["pre"], end["post"]), begin, end


def _interrupt(store, path):
    # This record is a disposition, never a substitute for a closing bracket.
    begin = store.get(path + "/begin")
    positions = []
    for pos in range(1, len(begin["order"]) + 1):
        for name in ("ticket", "started", "receipt", "answers", "obligation", "audit"):
            ref = f"{path}/{pos}/{name}"
            if store.has(ref):
                positions.append([pos, name, digest(store.get(ref, raw=True))])
    return store.once(
        path + "/unclosed",
        lambda: {
            "at": time_ns(),
            "begin": digest(begin),
            "retained": positions,
            "status": "interrupted",
            "eligible": False,
        },
    )


def reconcile(store, key):
    """Fence an interrupted attempt under its writer lock, also after expiry."""
    require(key in batches(), "unknown reconciliation key")
    with host.reserve_lock(store.root), store.writer(key):
        paths = _locations(store, key)
        if paths and not store.has(paths[-1] + "/end"):
            return _interrupt(store, paths[-1])


def _run(store, key, slots, scope, reservation, *, decision=None, assignment=None):
    w, budget, q, seal = scope
    prior = _locations(store, key)
    if prior:
        # Never resume a partial timing or treat an intrinsic failure as a retry.
        last = prior[-1]
        if not store.has(last + "/end"):
            _interrupt(store, last)
            return False
        previous, initial, end = _bracket(store, last, q)
        fields(initial, release=seal, workload=w.key)
        if (
            previous["valid"]
            or end["intrinsic"]
            or len(prior) == 3
            or not slots[0].block
        ):
            return False
        if store.branch == "independent":
            require(
                initial["grant"]["decision"] != decision,
                "replacement requires a new detached authorization",
            )
    path = f"attempts/{key}/{len(prior)}"
    idle = reservation.preflight()
    if not idle["development"] and not idle["health"]["valid"]:
        store.put("preflight/" + reservation.token, idle)
        raise ValueError(f"{key} preflight: " + ", ".join(idle["health"]["reasons"]))
    at = time_ns()
    grant = gates.grant(store, key, seal, decision, at, live=True)
    before = reservation.pre()
    block_id = secrets.token_hex(16)
    begin = {
        "assignment": assignment,
        "preflight": idle,
        "grant": grant,
        "pre": before,
        "order": [s.key for s in slots],
        "block_id": block_id,
        "workload": w.key,
        "release": seal,
        "at": at,
    }
    store.put(path + "/begin", begin)
    receipts = []
    intrinsic = False
    for pos, slot in enumerate(slots, 1):
        if time_ns() >= host.cutoff(grant | {"namespace": store.namespace}):
            _interrupt(store, path)
            return False
        store.clock()
        prefix = path + f"/{pos}"
        attempt = secrets.token_hex(16)
        ticket = {
            "slot": slot.key,
            "grant": digest(grant),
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
            "deadline_ns": grant["deadline_ns"],
            "reserve_ns": grant["reserve_ns"],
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


def execute(store, key, *, release=None, decision=None, assignment=None):
    require(
        store.namespace == "development"
        or (store.branch == "primary") == bool(assignment),
        "production assignment or independent authority required",
    )
    if assignment is not None:
        fields(assignment, key=key)
    slots = batches()[key]
    require(store.branch == "primary" or key == "R08/1", "exercise scope")
    if store.branch == "independent":
        from ..fleet.deadline import check_session_guard

        grant = gates.grant(store, key, release, decision, time_ns(), live=True)
        check_session_guard(host.cutoff(grant | {"namespace": store.namespace}))
    with store.writer(key), store.cost(key):
        with host.shared(store.root):
            scope = _scope(store, slots, True, release=release)
            if store.branch == "independent":
                require(grant["release"] == scope[3], "changed exercise release")
                gates.grant(store, key, scope[3], decision, time_ns(), live=True)
            if slots[0].audit:
                _reference(store, scope[0])
        while True:
            with host.reserve(store.root, scope[2]) as reservation:
                again = _run(
                    store,
                    key,
                    slots,
                    scope,
                    reservation,
                    decision=decision,
                    assignment=assignment,
                )
            # A real replacement needs a new, current decision. No partial retry.
            if not again or decision is not None or assignment is not None:
                return again


def _semantic(result):
    # The verified chain covers every complete group. Paths and wall times
    # differ across independent profiles, audits and physical restorations.
    return digest(
        [
            result["config"],
            result["initial"],
            result["groups"].record["tail"],
            result["counts"],
            result["terminal"],
        ]
    )


def _obligation(identity, slot, ticket):
    """The child issues a distinct audit identity only after installing its answers."""
    fields(identity, key=slot.audit, ticket=digest(ticket))
    attempt = identity["attempt"]
    require(
        isinstance(attempt, str) and attempt.strip() and attempt != ticket["attempt"],
        "invalid audit attempt",
    )
    return identity


class _Review:
    """Bounded immutable operands, confined to controller reads and final reduction."""

    def __init__(self, *, provisional=False):
        self.references = OrderedDict()
        self.minimal = OrderedDict() if provisional else None

    def check(self, store, w, slot, budget, ticket, identity, measured, audit, source):
        from .chunks import Rows

        items = measured, audit, source
        require(
            all(isinstance(item["groups"], Rows) for item in items),
            "missing authenticated traversal",
        )
        reuse = self.minimal is not None and slot.role == "minimal"
        if reuse:
            # Workload identity binds the physical events, calendar and query layout.
            # Each signed descriptor fixes its path, count, byte length and chain tip.
            key = digest(
                [
                    str(store.base),
                    store.version,
                    w.key,
                    slot.key,
                    budget,
                    ticket,
                    identity,
                    [item | {"groups": item["groups"].record} for item in items],
                ]
            )
            if key in self.minimal:
                for item in items:
                    item["groups"].authenticate()
                return json.loads(self.minimal[key])
        exposure = {}
        counters = service.verify(
            w,
            slot.policy,
            budget,
            measured,
            audit,
            source,
            exposure=exposure,
            references=self.references,
        )
        if reuse:
            if len(self.minimal) >= 256:
                self.minimal.popitem(last=False)
            self.minimal[key] = json.dumps([counters, exposure], allow_nan=False)
        return counters, exposure


# Profile publication rechecks the same minimal positions. No cached disposition,
# authorization, timing, eligibility or duplicate decision survives a new read.
_PUBLICATION = _Review(provisional=True)


def _answers(store, w, slot, budget, prefix, ticket, row, source, review=None):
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
    identity = _obligation(store.get(prefix + "/obligation"), slot, ticket)
    row["audit_attempted"] = True
    audit = store.get(prefix + "/audit")
    fields(audit, identity=identity)
    if review is None:
        exposure = {}
        counters = service.verify(
            w, slot.policy, budget, measured, audit["result"], source, exposure=exposure
        )
    else:
        counters, exposure = review.check(
            store, w, slot, budget, ticket, identity, measured, audit["result"], source
        )
    if exposure:
        row["checkpoint"] = exposure
    require(
        measured["initial"] == w.case.decision["live"]["initial"],
        "foreign initial state",
    )
    row.update(
        audit=True,
        audit_id=identity["attempt"],
        served=counters["queries"],
        audit_served=counters["queries"],
        verified=counters["queries"],
        counts=counters,
        semantic=_semantic(measured),
        audit_ns=audit["elapsed_ns"],
    )
    for label, item in (
        ("", measured),
        ("audit_", audit["result"]),
        ("reference_", source),
    ):
        for field in ("journal_bytes", "journal_ns"):
            timing[label + field] = item["groups"].record[field]
    if slot.role == "profile":
        row["profile"] = measured["profile"]


READ_ERROR = tuple(error for error in INVALID if error is not OSError) + (
    FileNotFoundError,
)


def _progress(store, w, slot, budget, prefix, ticket, row, source):
    """Recover authenticated progress separately from the launch verdict."""
    from .chunks import interrupted_rows

    comparable = not slot.audit or source is not None
    if comparable and not row.get("audit") and store.has(prefix + "/answers"):
        try:
            # Even a complete answer and matching audit cannot replace a receipt.
            result = {}
            _answers(store, w, slot, budget, prefix, ticket, result, source)
            row.update(
                {
                    k: v
                    for k, v in result.items()
                    if k in ("audit_id", "served", "verified", "audit", "audit_served")
                }
            )
            row.update(started=True, served_exact=True, verified_exact=True)
            return
        except READ_ERROR as exc:
            # The signed reference may itself have lost a nested group.
            if (
                isinstance(exc, FileNotFoundError)
                and exc.filename
                and Path(exc.filename).is_relative_to(store.base / "references")
            ):
                comparable = False
    if row["audit"] or slot.role == "native":
        return
    for name, field in [("answers", "served"), ("audit", "audit_served")]:
        if name == "audit" and not row["audit_attempted"]:
            continue
        key = prefix + "/" + name
        try:
            closed = store.has(key)
            if closed:
                item = store.get(key)
                fields(
                    item if name == "answers" else item["identity"],
                    ticket=digest(ticket),
                )
                if name == "audit":
                    fields(item["identity"], key=slot.audit, attempt=row["audit_id"])
                groups = item["result"]["groups"]
            else:
                groups = interrupted_rows(store, key)
            n = 0
            for i, group in enumerate(groups):
                g = w.groups[i]
                fields(group, tick=g.tick)
                service._check_answers(g, group["answers"])
                # Unclosed chunks are authenticated under this single-use position.
                row["started"] = True
                n += len(g.queries)
                row[field] = max(row[field] or 0, n)
            if comparable and closed and n == row["offered"] and name == "answers":
                row["served_exact"] = True
        except READ_ERROR:
            # Only the already authenticated prefix establishes progress.
            continue


def _failure(row, reason):
    row.update(status="failed", reason=reason, eligible=False)


def _disposition(store, row, record, slot, *, ticket, present):
    """Report published progress separately from what can be verified now."""
    output = record["output"]
    attempted = output["attempts"][slot.key]
    accepted = slot.key in output["eligible"]
    status = output.get("accounting", {}).get(slot.key, {})
    reason = output["excluded"].get(slot.key)
    row["generation"] = record["generation"]
    row["disposition"] = {
        "publication": record["status"],
        "qualified": accepted,
        "reason": reason,
        "physical": present,
        "authenticated_ticket": ticket,
        **status,
    }
    if (
        status.get("started")
        or accepted
        or (record["status"] == "accepted" and slot.position is not None)
    ):
        row["started"] = True
    if status.get("audit_attempted") or (accepted and slot.audit):
        row["audit_attempted"] = True
    if "reservation" in row:
        require(
            row["attempt"] == attempted
            and row["block_id"] == output["block"]
            and row["reservation"] == output["reservation"],
            "physical attempt contradicts signed identity",
        )
    else:
        row.update(
            attempt=attempted,
            block_id=output["block"],
            reservation=output["reservation"],
        )
    if record["status"] == "accepted" and row["actual_position"] is None:
        # A committed bracket certifies order, even after losing one receipt.
        row["actual_position"] = slot.position
    if (
        not ticket
        or row["status"] == "interrupted"
        or row["reason"] in ("missing_operand", "missing_audit")
        or (
            row["status"] == "failed"
            and (accepted or status.get("status") == "complete")
        )
    ):
        row.update(
            status="evidence_lost", eligible=False, reason=reason or "evidence_lost"
        )
    if row["offered"] is None:
        row["offered"] = status.get("offered")
        if row["offered"] is None and store.namespace == "production":
            row["offered"] = (
                0
                if slot.role == "native"
                else next(
                    r["queries"]
                    for r in read_design().recovery
                    if r["schedule"] == slot.schedule
                )
            )


def _child_signals(store, prefix, slot, ticket, row, anomalies):
    """Read each child witness separately before checking the parent receipt."""
    marker = False
    for name in ("started", "obligation") if slot.audit else ("started",):
        key = prefix + "/" + name
        try:
            if not store.has(key):
                continue
            witness = store.get(key)
        except INVALID:
            # Only a missing reference permits this accounting-only path.
            if anomalies is None:
                raise
            anomalies.append("unreadable_" + name)
            continue
        try:
            if name == "started":
                fields(witness, ticket=digest(ticket))
                marker = True
            else:
                identity = _obligation(witness, slot, ticket)
                row.update(audit_attempted=True, audit_id=identity["attempt"])
        except READ_ERROR:
            # An authenticated but conflicting identity cannot be treated as loss.
            if anomalies is not None:
                anomalies.append("invalid_" + name + "_identity")
            raise
        row["started"] = True
    return marker


def _launch(receipt, ticket, q, grant, w, last, end, pos, interruption):
    """Authenticate the launcher independently of answer and reference availability."""
    fields(receipt, ticket=digest(ticket))
    cutoff = grant["deadline_ns"] - grant["reserve_ns"]
    require(
        type(ticket["at"]) is int and max(grant["at"], last) <= ticket["at"] < cutoff,
        "attempt order",
    )
    if end is not None:
        require(
            end["receipts"][pos - 1] == digest(receipt) and ticket["at"] <= end["at"],
            "receipt closure",
        )
    if interruption is not None:
        require(ticket["at"] <= interruption["at"], "late interrupted ticket")
        for name, item in (("ticket", ticket), ("receipt", receipt)):
            require(
                [r[2] for r in interruption["retained"] if r[:2] == [pos, name]]
                == [digest(item)],
                "interrupted position identity",
            )
    launch = receipt["launch"]
    if launch is None:
        require("failure" in receipt, "missing launch")
        return None, ticket["at"]
    fields(launch, reservation=ticket["reservation"], cutoff_ns=cutoff)
    require(
        type(launch["elapsed_ns"]) is int
        and launch["elapsed_ns"] > 0
        and type(launch["served"]) is int
        and launch["served"] >= 0
        and type(launch["returncode"]) is int
        and type(launch["timeout"]) is bool
        and type(launch["pid"]) is int
        and launch["pid"] > 0,
        "launch counters",
    )
    if "failure" in receipt and "completed_ns" not in receipt:
        require(
            receipt["failure"] == "LaunchError"
            and (launch["timeout"] or launch["returncode"] != 0)
            and "context" not in launch
            and "stratum" not in receipt,
            "contradictory launch failure",
        )
        return launch, ticket["at"]
    completed = receipt["completed_ns"]
    _check_time(w, completed)
    fields(launch, context=q["context"], timeout=False, returncode=0)
    fields(receipt, stratum=q["stratum"])
    require(
        type(completed) is int
        and ticket["at"] <= completed < cutoff
        and (end is None or completed <= end["at"])
        and (interruption is None or completed <= interruption["at"]),
        "launch completion",
    )
    return launch, completed


def _records(store, key, slots, cache, proposal, committed, review):
    paths = _locations(store, key, committed=committed)
    if not paths:
        return
    scope_error = None
    try:
        model = slots[0].model
        if model not in cache:
            case = inputs.projection(store, model)
            manifest = inputs.ready(store, case)
            calendars = inputs.schedules(case)
            pool = service.verify_size(calendars, store.get(f"inputs/{model}/sizing"))
            require(
                manifest["keys"] == {w.schedule: w.key for w in calendars},
                "calendar lineage",
            )
            require(pool == manifest["pool_bytes"], "sizing differs")
            cache[model] = ({w.schedule: w for w in calendars}, pool, case, manifest)
        calendars, budget, case, manifest = cache[model]
        w = calendars[slots[0].schedule]
        schedule = workload.metadata(w)
    except READ_ERROR as exc:
        scope_error = "input_or_release_" + type(exc).__name__

    source = None
    prior = None
    for number, path in enumerate(paths):
        record = committed.get(number)
        allowed, prior = prior, None
        q = None
        grant = {}
        block_error = scope_error
        disturbed = False
        reference_error = None
        end = interruption = None
        receipts_bound = False
        if not block_error:
            try:
                begin = store.get(path + "/begin")
                qualification, seal = gates.check(
                    store, case, manifest, release=begin["release"]
                )
                grant = begin["grant"]
                require(
                    grant
                    == gates.grant(
                        store, key, seal, grant["decision"], begin["at"], live=False
                    ),
                    "grant lineage",
                )
                q = qualification
                # A lost cold reference prevents verification, but the grant,
                # ticket and physical query layout still identify child work.
                if slots[0].audit and source is None:
                    try:
                        reference = store.get("references/" + w.schedule)
                        require(isinstance(reference, dict), "invalid reference")
                        source = reference
                    except READ_ERROR as exc:
                        reference_error = "unavailable_reference_" + type(exc).__name__
                fields(
                    begin["preflight"],
                    stratum=q["stratum"],
                    reservation=begin["pre"]["reservation"],
                    development=q["injected"],
                )
                idle = begin["preflight"]
                require(
                    idle["health"] == host.idle_health(q, idle["before"], idle["after"])
                    and (q["injected"] or idle["health"]["valid"]),
                    "failed preflight",
                )
                require(not number or allowed == seal, "ineligible replacement")
                fields(
                    begin, workload=w.key, release=seal, order=[s.key for s in slots]
                )
                fields(begin["pre"], stratum=q["stratum"], position="pre")
                _check_time(w, begin["at"])
                if record is not None:
                    fields(begin, assignment=acceptance.assignment(record["grant"]))
                if store.has(path + "/end"):
                    decision, begin, end = _bracket(store, path, q)
                    _check_time(w, end["at"])
                    close_by = grant["deadline_ns"]
                    if store.branch == "independent":
                        close_by -= grant["reserve_ns"]
                    require(end["at"] < close_by, "late block closure")
                    require(
                        len(end["receipts"]) == len(slots) and begin["at"] <= end["at"],
                        "block coverage",
                    )
                    observed = {
                        p.name for p in (store.base / path).iterdir() if p.is_dir()
                    }
                    expected = {str(i + 1) for i in range(len(slots))}
                    # A lost sibling can invalidate coverage without changing
                    # the closing digest of this position's receipt.
                    receipts_bound = observed <= expected
                    require(
                        observed == expected or record is not None and receipts_bound,
                        "slot inventory",
                    )
                    if not decision["valid"]:
                        disturbed = not end["intrinsic"]
                        if disturbed and slots[0].block:
                            prior = seal
                        block_error = "external_" + "_".join(decision["reasons"])
                else:
                    # An interrupted block can retain attributable launches.
                    if store.has(path + "/unclosed"):
                        interruption = store.get(path + "/unclosed")
                        fields(
                            interruption,
                            begin=digest(begin),
                            status="interrupted",
                            eligible=False,
                        )
                    block_error = "unclosed_block"
                    receipts_bound = True
            except READ_ERROR as exc:
                block_error = "unclosed_or_invalid_block_" + type(exc).__name__
        if reference_error:
            block_error = reference_error
        rows = []
        last = 0
        for pos, slot in enumerate(slots, 1):
            prefix = path + f"/{pos}"
            present = (store.base / prefix).exists()
            if record is None and not present:
                continue
            row = {
                "slot": slot.key,
                "release": None,
                "decision": None,
                "attempt": None,
                "block_id": None,
                "block_attempt": number,
                "attempted_position": slot.position,
                "actual_position": None,
                "block_valid": not block_error,
                "eligible": False,
                "status": "interrupted",
                "reason": block_error,
                "started": None,
                "audit_attempted": False,
                "audit_served": None,
                "served": None,
                "served_exact": False,
                "offered": None,
                "verified": None,
                "verified_exact": False,
                "audit": False,
                "disturbed": disturbed,
            }
            rows.append(row)
            context = not scope_error and q is not None
            if not scope_error:
                row["offered"] = schedule["queries"] if slot.role != "native" else 0
            if context:
                row.update(
                    release=seal,
                    decision=grant.get("decision") if isinstance(grant, dict) else None,
                    grant=digest(grant),
                    host=q["context"]["boot"],
                    qualification=gates._identity(q),
                    workload=w.key,
                    stratum=q["stratum"],
                    pool_bytes=budget,
                    calendar=schedule,
                    gaps=schedule["gaps"],
                    ticks_per_second=w.ticks_per_second,
                )
            anomalies = [] if reference_error else None
            authenticated = False
            try:
                # A position can exist before the first atomic installation. Its
                # signed ticket and start remain readable even without a bracket.
                ticket = store.get(prefix + "/ticket")
                fields(
                    ticket,
                    slot=slot.key,
                    position=slot.position,
                    configuration=slot.configuration,
                )
                require(
                    all(
                        isinstance(ticket[k], str) and ticket[k]
                        for k in ("attempt", "block_id", "reservation")
                    ),
                    "missing attempt identity",
                )
                row.update(
                    attempt=ticket["attempt"],
                    block_id=ticket["block_id"],
                    reservation=ticket["reservation"],
                )
                if context:
                    fields(
                        ticket,
                        workload=w.key,
                        stratum=q["stratum"],
                        pool_bytes=budget,
                        release=seal,
                        grant=digest(begin["grant"]),
                        block_id=begin["block_id"],
                        reservation=begin["pre"]["reservation"],
                    )
                    _check_time(w, ticket["at"])
                    last = max(last, ticket["at"])
                authenticated = True
                marker = _child_signals(store, prefix, slot, ticket, row, anomalies)
                if not context or (
                    reference_error and not store.has(prefix + "/receipt")
                ):
                    continue
                receipt = store.get(prefix + "/receipt")
                if not receipts_bound:
                    continue
                launch, last = _launch(
                    receipt, ticket, q, grant, w, last, end, pos, interruption
                )
                if reference_error and not launch:
                    continue
                if launch:
                    require(launch["served"] <= row["offered"], "excess launch count")
                    if reference_error:
                        # The meter advances only at whole query groups. A
                        # zero reading cannot exclude additional unrecorded work.
                        served = launch["served"]
                        if "failure" in receipt:
                            require(
                                "completed_ns" not in receipt,
                                "contradictory launch status",
                            )
                            for group in w.groups:
                                if not served:
                                    break
                                served -= len(group.queries)
                            require(served == 0, "partial query group")
                        else:
                            require(served == row["offered"], "incomplete service")
                        row.update(started=True, served=launch["served"] or None)
                        continue
                    row.update(
                        actual_position=slot.position,
                        launch=launch,
                        started=True,
                        served=launch["served"] or None,
                    )
                if "failure" in receipt:
                    _failure(
                        row,
                        "timeout"
                        if launch and launch["timeout"]
                        else "worker_" + receipt["failure"],
                    )
                    continue
                for name in (
                    ("answers", "audit", "obligation") if slot.audit else ("answers",)
                ):
                    require(
                        receipt["artifacts"][name]
                        == digest(store.get(prefix + "/" + name, raw=True)),
                        "changed child artifact",
                    )
                require(
                    marker and store.has(prefix + "/started"),
                    "missing child start",
                )
                row.update(
                    status="complete",
                    eligible=not block_error,
                    installation_ns=receipt["installation_ns"],
                )
                _answers(store, w, slot, budget, prefix, ticket, row, source, review)
                row.update(served_exact=True, verified_exact=True)
                if slot.audit:
                    require(
                        row["timing"]["synchronized"] is True
                        and row["served"] == launch["served"]
                        and row["service_ns"] <= launch["elapsed_ns"],
                        "resource support",
                    )
            except INVALID as exc:
                if not authenticated:
                    if record is None:
                        row.update(
                            status="orphan",
                            attempt=None,
                            block_id=None,
                            reason="missing_ticket"
                            if isinstance(exc, FileNotFoundError)
                            else "invalid_ticket",
                        )
                    continue
                if not isinstance(exc, READ_ERROR):
                    raise
                if reference_error:
                    row["reason"] = "invalid_launch_without_reference"
                    continue
                if isinstance(exc, FileNotFoundError):
                    if str(exc.filename).endswith("/receipt") and record is None:
                        row.update(reason="missing_receipt", status="interrupted")
                        continue
                    reason = (
                        "missing_audit"
                        if str(exc.filename).endswith(("/audit", "/obligation"))
                        else "missing_operand"
                    )
                else:
                    reason = "invalid_" + type(exc).__name__
                _failure(row, reason)
            finally:
                if authenticated and context and not row["verified_exact"]:
                    _progress(store, w, slot, budget, prefix, ticket, row, source)
                if record is not None:
                    _disposition(
                        store, row, record, slot, ticket=authenticated, present=present
                    )
                if anomalies:
                    row["reason"] = "+".join([row["reason"], *anomalies])
        if prior and any(
            r["status"] == "failed" and not (r.get("launch") or {}).get("sync_failure")
            for r in rows
        ):
            prior = None
        if len(rows) != len(slots) or any(r["attempt"] is None for r in rows):
            prior = None
            for row in rows:
                row.update(
                    block_valid=False,
                    eligible=False,
                    reason=row["reason"] or "incomplete_block",
                )
        if not acceptance.resolve(
            store, path, number, key, rows, proposal if path == paths[-1] else None
        ):
            prior = None
        yield from rows


def verify(store, key=None):
    """Final scientific reader. Production always requires committed authorization."""
    return _verify(store, key, None)


def proposed(store, grant, receipt):
    """Controller-only provisional readback of one assignment during publication."""
    key = grant["task"]["key"]
    rows = _verify(store, key, (grant, receipt))
    for row in rows:
        if row["publication"] == "provisional":
            row.update(would_qualify=row["eligible"], eligible=False)
    return rows


def _verify(store, key, proposal):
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
    inventory = (
        acceptance.inventory(store, {name: registry[name] for name in keys})
        if proposal is None
        else {}
    )
    review = None
    if store.branch == "primary":
        if proposal is not None:
            review = _PUBLICATION
        elif key is None:
            review = _Review()
    for name in keys:
        rows.extend(
            _records(
                store,
                name,
                registry[name],
                cache,
                proposal if name == key else None,
                inventory.get(name, {}),
                review,
            )
        )

    duplicates = Counter(row["attempt"] for row in rows if row["attempt"])
    audits = Counter(row["audit_id"] for row in rows if row.get("audit_id"))
    for row in rows:
        if duplicates[row["attempt"]] > 1 or audits[row.get("audit_id")] > 1:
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
