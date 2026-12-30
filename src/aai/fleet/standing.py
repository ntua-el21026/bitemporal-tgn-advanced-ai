"""Bounded N03 grants under an operator capacity and a policy-signed lane set."""

import json
from collections import Counter
from functools import lru_cache
from pathlib import Path
from time import time_ns

from .. import admission, campaign
from ..design import require
from ..lineage import digest, fields, pins
from . import authority, budget, graph, numerics, storage


def reader_classes(slots):
    """Index allowed jobs once per distinct numerical class in this placement."""
    jobs = graph.compile_plan()
    classes = {}
    seen = set()
    for slot in slots.values():
        runtime = slot["runtime"]
        for key in slot["allowed"]:
            if (runtime, key) in seen:
                continue
            seen.add((runtime, key))
            task = jobs[key]
            classes.setdefault((task["member"], task["profile"]), set()).add(runtime)
    return classes


def readers(cap, permit, inventory):
    """Validate processor and memory isolation against the enrolled physical topology."""
    terms = cap["standing"]["capture"]
    local = terms.get("reader_cpus", [])
    if "reader_cpu" in terms:
        require(not local, "ambiguous local reader pool")
        local = [terms["reader_cpu"]]
    require(
        len(set(local)) == len(local) and all(type(i) is int and i >= 0 for i in local),
        "invalid local reader partition",
    )
    if local:
        memory = terms.get("reader_memory", terms["memory"] // len(local))
        require(
            budget.natural(memory) and len(local) * memory <= terms["memory"],
            "unbounded local readers",
        )
        controller = permit["hosts"][authority.role(permit, "controller")]
        if "reader_cpus" in controller:
            require(
                set(local) <= set(controller["reader_cpus"]), "unapproved local reader"
            )
    remote = terms.get("readers", [])
    if not remote:
        return
    used, names = set(), set()
    memory, width = Counter(), Counter()
    qualified = {}
    for slot in cap["slots"].values():
        host = slot["host_id"]
        memory[host] += slot["memory"]
        width[host] += 1
        used.add((slot["boot"], slot["core"]))
        for profile in slot["envelopes"]:
            qualified.setdefault(profile, set()).add(slot["runtime"])
    classes = (
        reader_classes(cap["slots"]) if any("members" in r for r in remote) else {}
    )
    for spec in remote:
        eligible = qualified
        if "members" in spec:
            members = set(spec["members"])
            require(members and len(members) == len(spec["members"]), "reader members")
            eligible = {}
            profiles = set(spec["profiles"])
            matched = set()
            for (member, profile), variants in classes.items():
                if member in members and profile in profiles:
                    matched.add(member)
                    eligible.setdefault(profile, set()).update(variants)
            require(matched == members, "unplaced reader member")
        name, cpu, identity = spec["name"], spec["cpu"], spec["host_id"]
        h = permit["hosts"][identity]
        fields(h, protected=True, paid=False, held=False)
        require(
            h["role"] == "worker" or (h["role"] == "reader" and not h["worker_cpus"]),
            "reader outside diagnostic partition",
        )
        fields(spec, boot=inventory["boots"][identity])
        require(
            isinstance(name, str)
            and name
            and not name.startswith("local/")
            and name not in names
            and type(cpu) is int
            and cpu >= 0
            and cpu in h["reader_cpus"]
            and budget.natural(spec["memory"])
            and cap["issued_ns"] < spec["until_ns"] <= h["until_ns"]
            and spec["profiles"]
            and all(
                k in eligible and eligible[k] <= set(h["runtimes"])
                for k in spec["profiles"]
            )
            and isinstance(spec["command"], list)
            and spec["command"]
            and all(isinstance(part, str) and part for part in spec["command"])
            and Path(spec["command"][0]).is_absolute()
            and ".." not in Path(spec["command"][0]).parts,
            "unqualified remote reader",
        )
        position = spec["boot"], h["cpu_cores"][str(cpu)]
        memory[identity] += spec["memory"]
        width[identity] += 1
        require(
            position[1] not in ("", None)
            and position not in used
            and memory[identity] <= h["memory"]
            and width[identity] <= h["width"],
            "reader and producer capacity overlap",
        )
        names.add(name)
        used.add(position)


def configuration(cap, permit):
    """The operator restricts task IDs, cold starts, transfer, collection and storage."""
    from . import policy

    spec = cap["standing"]
    require(
        set(spec["outside"]) == set(cap["storage"])
        and all(type(n) is int and n >= 0 for n in spec["outside"].values()),
        "external volume coverage",
    )
    require(
        "continuation" in permit
        and not {"index", "renewed_until", "archive"}.intersection(spec)
        and cap["pricing"] == "diagnosis"
        and spec["revocation"] == "policy-and-local"
        and budget.natural(spec["renew_ns"])
        and spec["renew_ns"] <= permit["max_lease_ns"],
        "standing boundaries",
    )
    for k in ("bytes", "memory", "depth", "reserve"):
        require(budget.natural(spec["capture"][k]), "unbounded capture")
    pins(*spec.get("retain", []))
    jobs = graph.compile_plan()
    for lane, slot in cap["slots"].items():
        if (
            "launch" in slot
            or "numerical_launch" in permit
            or numerics.COMPATIBLE in slot["members"]
        ):
            numerics.identity(lane, slot)
            if "numerical_launch" in permit:
                binding = permit["numerical_launch"]
                fields(slot["launch"], scanner=binding["scanner"])
                if numerics.COMPATIBLE in slot["members"]:
                    fields(
                        slot,
                        role="cpu",
                        host_id=binding["host_id"],
                        runtime=binding["runtime"],
                    )
                    fields(
                        permit["carry_from"]["members"],
                        **{numerics.COMPATIBLE: binding["decision"]},
                    )
        require(
            slot.get("allowed") and len(set(slot["allowed"])) == len(slot["allowed"]),
            "explicit task set required",
        )
        require(
            type(slot.get("align_restart", False)) is bool
            and type(slot.get("resident_width", 1)) is int
            and slot.get("resident_width", 1) in (1, 2, 4),
            "invalid restart or resident width",
        )
        allowed = set(slot["allowed"])
        narrow = slot | {"allowed": allowed}
        for key in allowed:
            task = jobs[key]
            require(
                not task["exclusive"]
                and not graph.reason(task, narrow, cap["issued_ns"]),
                "outside diagnostic placement",
            )
            storage.charge(slot, task)
            policy._limits(cap, permit, task["profile"])
    return spec | {"capacity": cap}


def load(folder, config):
    from . import policy

    if "standing" not in config:
        return None
    permit = authority.activation(folder)
    proof = budget.approved(folder, "binding")
    cap = policy._capacity(folder, permit, proof, time_ns())
    require(
        config == policy._lanes(permit, proof, cap, folder=folder),
        "different delegated placement",
    )
    return cap["standing"] | {
        "capacity": cap,
        "identity": digest(config),
        "permit": permit,
    }


def retain(folder, config, auth, grant):
    """Continue an explicitly retained grant under its original signed deadlines."""
    from .controller import _placement

    pin = grant["standing"]
    if pin == auth["identity"]:
        return config, auth["capacity"]
    pins(pin)
    require(pin in auth.get("retain", ()), "placement no longer authorized")
    archive = auth.setdefault("archive", {})
    if pin not in archive:
        trust = authority.placement_trust(folder, pin, standing=True)

        def original(name, subdir, identity):
            pins(identity)
            path = folder / subdir / identity
            doc = authority.verify(
                trust,
                name,
                path.with_suffix(".json").read_bytes(),
                path.with_suffix(".sig").read_bytes(),
            )
            require(digest(doc) == identity, "changed signed placement archive")
            return doc

        lanes = original("lanes", "placements", pin)
        cap = original("capacity", "measurements", lanes["evidence"])
        fields(
            lanes,
            clock=config["clock"],
            code=config["code"],
            standing=digest(cap["standing"]),
            slots=cap["slots"],
        )
        fields(
            cap,
            clock=config["clock"],
            binding=auth["capacity"]["binding"],
            protected=True,
            paid=False,
            pricing="diagnosis",
        )
        archive[pin] = lanes, cap
    lanes, cap = archive[pin]
    task = grant["task"]
    slot = config["slots"][grant["lane"]]
    require(
        _placement(slot) == grant["placement"]
        and not graph.reason(task, slot, grant["issued_ns"])
        and grant["admission"] == auth["capacity"]["admissions"][task["member"]]
        and grant["charge"] == storage.charge(slot, task)
        and grant["collect_until"]
        + auth["capacity"]["overheads"]["close"]["observed_ns"]
        < min(slot["until_ns"], auth["capacity"]["expires_ns"]),
        "incompatible live reservation",
    )
    return lanes, cap


def renewal(folder, permit, frame, now):
    """Only callable by the authenticated dispatcher over the policy service socket."""
    from . import policy

    proof = policy._binding(folder, permit, frame["clock"])
    cap = policy._capacity(folder, permit, proof, now)
    fields(frame, purpose="renew", evidence=digest(cap), clock=proof["clock"])
    require("standing" in cap and not (folder / "revoked").exists(), "policy revoked")
    return {
        "evidence": frame["evidence"],
        "at": now,
        "until_ns": min(cap["expires_ns"], now + cap["standing"]["renew_ns"]),
    }


def current(c, now):
    from . import policy

    auth = c.standing
    cap = auth["capacity"]
    require(
        not (c.folder / "revoked").exists()
        and cap["issued_ns"] <= now < cap["expires_ns"],
        "revoked or expired assignment",
    )
    if now >= auth.get("renewed_until", 0):
        response = policy._call(
            auth["permit"],
            {"purpose": "renew", "clock": c.clock(), "evidence": c.config["evidence"]},
        )
        fields(response, evidence=c.config["evidence"])
        require(
            now
            <= response["at"]
            <= time_ns()
            < response["until_ns"]
            <= min(cap["expires_ns"], response["at"] + auth["renew_ns"]),
            "expired supervision",
        )
        auth["renewed_until"] = response["until_ns"]
    return cap


def cut(c):
    # Approval is scoped to the task and its accepted parents. An adverse
    # local disposition remains in the ledger and blocks its descendants and
    # assessment. The controller's global run and revocation gates still apply.
    require(
        not c.row()["assessment"] and c.row()["mode"] == "running",
        "changed phase or stopped controller",
    )
    return {
        "failed": [
            key
            for (key,) in c.db.execute(
                "select id from tasks where state in ('failed','unresolved')"
            )
        ],
        "intrinsic": [],
        "assessment": None,
        "reservations": {
            k: {"stop": end if status == "captured" else stop, "collect_until": end}
            for k, status, stop, end in c.db.execute(
                """select token,status,json_extract(cast(grant as text),'$.stop'),
                          json_extract(cast(grant as text),'$.collect_until')
                   from attempts where ended is null"""
            )
        },
    }


@lru_cache(maxsize=128)
def member_path(root, member):
    """Memoize the immutable roster lookup only, never the existence or contents."""
    ds, model, seed = member.split("/")
    return admission.decision_path(root, (ds, model, int(seed)))


class ReachableIndex(graph.DiagnosticIndex):
    """Skip ranking jobs with no reachable lane, preserving all timing checks."""

    def __init__(self, jobs, cap):
        super().__init__(jobs, cap)
        # Intern identical placement sets. Diagnostic replicas usually share a
        # broad key inventory; do not generate or retain additional payloads.
        shared = {}
        self._lanes = {}
        for lane, slot in cap["slots"].items():
            keys = frozenset(slot["allowed"])
            self._lanes[lane] = shared.setdefault(keys, keys)
        self._groups = len(shared)

    def match(self, jobs, ready, free, timing):
        if not ready or not free:
            return {}
        # A key is excluded from a replica group only if ALL free lanes in
        # the group defer it. Never propagate a deferral to another host.
        blocked = {}
        for lane, slot in free.items():
            group = self._lanes[lane]
            if group in blocked and not blocked[group]:
                continue
            denied = slot.get("deferred")
            if not denied:
                blocked[group] = ()
            elif group not in blocked:
                blocked[group] = denied
            elif blocked[group] is not denied:
                blocked[group] = set(blocked[group]).intersection(denied)
        # When every endpoint class is available, all edges can be productive.
        # Avoid building an inventory as large as the original.
        if len(blocked) == self._groups and not any(blocked.values()):
            return super().match(jobs, ready, free, timing)
        reachable = set()
        for keys, denied in blocked.items():
            available = ready.keys() & keys
            if denied:
                available.difference_update(denied)
            reachable.update(available)
        if not reachable:
            return {}
        narrowed = {key: ready[key] for key in reachable}
        return super().match(jobs, narrowed, free, timing)


def _index(c):
    if "index" not in c.standing:
        c.standing["index"] = ReachableIndex(c.graph, c.standing["capacity"])
    return c.standing["index"]


def advance(c):
    """Rebuild once on restart. Only accepted parents can unlock new work."""
    if getattr(c, "to_advance", None) is None:
        c.advance()
        c.to_advance = set()
    if not c.to_advance:
        return
    children = _index(c).children
    candidates = {key for parent in c.to_advance for key in children.get(parent, ())}
    accepted = {}

    def done(parent):
        if parent not in accepted:
            accepted[parent] = c.db.execute(
                "select 1 from tasks where id=? and state='accepted'", (parent,)
            ).fetchone()
        return accepted[parent]

    with c.db:
        c.db.executemany(
            "update tasks set state='ready',ready=? where id=? and state='waiting'",
            (
                (time_ns(), key)
                for key in candidates
                if all(map(done, c.graph[key]["parents"]))
            ),
        )
    c.to_advance.clear()


def plan(c, at, free):
    """Read only ready IDs. Materialize positions for matched tasks alone."""
    from . import policy

    c.next_open = budget.COURSE_END
    auth = c.standing
    current(c, at)
    index = _index(c)
    eligible = {}
    ready = {}
    for key, since in c.db.execute("select id,ready from tasks where state='ready'"):
        if key not in index.edges:
            continue
        member = c.graph[key]["member"]
        if member not in eligible:
            eligible[member] = member_path(c.root, member).exists()
        if eligible[member]:
            ready[key] = since

    if not ready:
        return []
    terms = auth["capture"]
    depth, held = c.db.execute(
        """select count(*), coalesce(sum(size),0) from captures
           join attempts using(token) where status='captured' and ended is null"""
    ).fetchone()
    if depth >= terms["depth"] or held >= terms["bytes"]:
        reason = "capture queue at capacity"
        offers = {}
    else:
        reason = "no compatible ready task in the protected window"
        offers = index.match(c.graph, ready, free, policy.timing(c, at, free))
    idle = {k: reason for k in free if k not in offers}
    if idle and getattr(c, "idle", None) != idle:
        with c.db:
            c.log("wait", reasons=idle, ready=len(ready))
    c.idle = idle
    if not offers:
        return []
    c.ready = {}
    for key in offers.values():
        remaining, prior = c.db.execute(
            "select remaining,release from tasks where id=? and state='ready'", (key,)
        ).fetchone()
        task = c.graph[key] | {"since": ready[key], "prior": prior}
        if task["family"] == "isolated":
            task["groups"] = json.loads(remaining)
        c.ready[key] = task
    # The compatible-only owner cannot borrow another slot. Give the
    # actual eligible offer first access to newly released space, once.
    offers = dict(
        sorted(
            offers.items(),
            key=lambda pair: c.graph[pair[1]]["member"] != numerics.COMPATIBLE,
        )
    )
    doc = proposal(c, offers, time_ns())
    return {k: v["key"] for k, v in doc["wave"].items()}, doc


def proposal(c, offers, now):
    from . import policy

    cap = current(c, now)
    wave = policy.choose(
        offers,
        c.slots,
        cut(c),
        cap,
        c.standing["permit"],
        c.graph,
        now,
        c.supervise_until,
        capture=True,
    )
    return {
        "profile": authority.PROFILE,
        "purpose": "standing",
        "wave": wave,
        "slots": c.slots,
        "issued_ns": now,
        "expires_ns": cap["expires_ns"],
        "reserve_ns": cap["overheads"]["close"]["observed_ns"],
        "sequence": -now,
        "standing": c.standing["identity"],
    }


def dependencies(c, task):
    records = {}
    for key in (*task["parents"], task["key"]):
        row = c.db.execute(
            "select state,generation,remaining from tasks where id=?", (key,)
        ).fetchone()
        require(
            row and (key == task["key"] or row["state"] == "accepted"),
            "uncommitted dependency",
        )
        prior = [
            (gen, status, json.loads(out))
            for gen, status, out in c.db.execute(
                "select generation,status,output from attempts where id=? and ended is not null order by generation",
                (key,),
            )
            if out is not None
        ]
        if key != task["key"]:
            require(
                prior and prior[-1][:2] == (row["generation"], "accepted"),
                "missing accepted dependency",
            )
        records[key] = [json.loads(row["remaining"]), prior]
    return digest(records)


def bind(c, g, doc):
    t = g["task"]
    require(
        not t["exclusive"] and doc["standing"] == c.standing["identity"],
        "unapproved grant",
    )
    slot = c.slots[g["lane"]]
    if "launch" in slot:
        g["launch"] = numerics.identity(g["lane"], slot)
    if t["family"] == "isolated":
        if slot.get("resident_width", 1) > 1:
            g["resident_width"] = slot["resident_width"]
    elif (
        slot.get("align_restart")
        and slot.get("chunk")
        and t["family"] not in ("catalog", "intervention")
    ):
        remaining = json.loads(
            c.db.execute(
                "select remaining from tasks where id=?", (t["key"],)
            ).fetchone()[0]
        )
        accepted = len(t["groups"]) - len(remaining)
        require(t["groups"][accepted:] == remaining, "discontinuous assignment")
        g.update(accepted_prefix=accepted, chunk=budget.chunk(t, slot, accepted))
    g.update(
        standing=doc["standing"],
        authority=doc["standing"],
        decision=doc["standing"],
        sequence=doc["sequence"],
        decision_until=doc["expires_ns"],
        issued_ns=doc["issued_ns"],
        cut_id=dependencies(c, t),
        stop=doc["wave"][g["lane"]]["stop"],
        collect_until=doc["wave"][g["lane"]]["stop"]
        + doc["wave"][g["lane"]]["collection_ns"],
        charge=storage.charge(c.slots[g["lane"]], t),
    )


def verify(g, lanes, cap, now, *, collecting=False, identity=None):
    """Validate the same restricted delegation on the controller and the CPU owner."""
    task = g["task"]
    lane = g["lane"]
    s = lanes["slots"][lane]
    if "launch" in s:
        fields(g, launch=numerics.identity(lane, s))
    else:
        require(
            "launch" not in g and task["member"] != numerics.COMPATIBLE,
            "unbound launch",
        )
    pin = identity or digest(lanes)
    pins(pin, g["cut_id"])
    aligned = (
        s.get("align_restart")
        and s.get("chunk")
        and task["family"] not in ("catalog", "intervention", "isolated")
    )
    require(
        bool(aligned) == ("accepted_prefix" in g)
        and g.get("resident_width", 1)
        == (s.get("resident_width", 1) if task["family"] == "isolated" else 1),
        "unexpected restart or package scope",
    )
    fields(
        g,
        namespace="production",
        code=lanes["code"],
        decision=pin,
        authority=pin,
        standing=pin,
        decision_until=cap["expires_ns"],
        sequence=-g["issued_ns"],
        cpu=s["cpu"],
        runtime=s["runtime"],
        boot=s["boot"],
        chunk=budget.chunk(task, s, g.get("accepted_prefix")),
        lease_ns=s["lease_ns"],
        admission=cap["admissions"][task["member"]],
        charge=storage.charge(s, task),
    )
    terms = cap["windows"][task["profile"]]
    require(
        not task["exclusive"]
        and task["key"] in s["allowed"]
        and not graph.reason(task, s, now)
        and cap["issued_ns"] <= g["issued_ns"] <= now
        and now < (g["collect_until"] if collecting else g["stop"])
        and g["stop"] == g["issued_ns"] + terms["work_ns"]
        and g["collect_until"] == g["stop"] + terms["collection_ns"]
        and g["collect_until"] + cap["overheads"]["close"]["observed_ns"]
        < min(s["until_ns"], cap["expires_ns"], campaign.limit(lanes["clock"])),
        "outside standing grant",
    )


def worker(job, g, clock):
    folder = job / "fleet"
    lanes = budget.approved(folder, "lanes")
    fields(lanes, clock=clock)
    auth = load(folder, lanes)
    require(
        auth
        and not (job.parent.parent / "stop").exists()
        and not (folder / "revoked").exists(),
        "revoked lane",
    )
    verify(g, lanes, auth["capacity"], time_ns(), identity=auth["identity"])
    from . import preparation

    return preparation.worker_phase(auth["permit"], lanes, g)


def check(c, g, now, *, collecting=False):
    checked = _check_once(c, g, now, collecting)
    if checked >= c.standing["renewed_until"]:
        # Ledger and worker checks can straddle supervision expiry. Reauthorize
        # and validate the same grant once, with its original deadlines.
        checked = _check_once(c, g, checked, collecting)
    require(checked < c.standing["renewed_until"], "expired authorization")


def _check_once(c, g, now, collecting):
    from .controller import _placement

    current(c, now)
    lanes, cap = retain(c.folder, c.config, c.standing, g)
    t = g["task"]
    key = t["key"]
    lane = g["lane"]
    verify(g, lanes, cap, now, collecting=collecting, identity=g["standing"])
    actual = c.db.execute(
        "select state,generation,remaining from tasks where id=?", (key,)
    ).fetchone()
    fields(t, **{k: v for k, v in c.graph[key].items() if k != "groups"})
    remaining = json.loads(actual["remaining"])
    require(
        t["groups"]
        == (remaining if t["family"] == "isolated" else c.graph[key]["groups"])
        and (
            "accepted_prefix" not in g
            or remaining == t["groups"][g["accepted_prefix"] :]
        )
        and g["placement"] == _placement(c.slots[lane])
        and g["cut_id"] == dependencies(c, t),
        "changed positions or parent",
    )
    if "generation" in g:
        from . import physical

        pins(g["physical"])
        require(
            digest(physical._read(c, "issue/" + g["token"])) == g["physical"],
            "missing or changed storage decision",
        )
        require(
            actual["state"] == "active"
            and actual["generation"] == g["generation"]
            and c.db.execute(
                """select 1 from attempts where id=? and lane=? and token=?
                    and generation=? and ended is null""",
                (key, lane, g["token"], g["generation"]),
            ).fetchone(),
            "superseded generation",
        )
    else:
        require(
            actual["state"] == "ready"
            and not c.db.execute(
                "select 1 from attempts where lane=? and ended is null and status!='captured'",
                (lane,),
            ).fetchone(),
            "occupied lane or duplicate claim",
        )
    if not collecting:
        require(
            c.row()["mode"] == "running"
            and c.present(lane, now)
            and g["collect_until"] < c.supervise_until,
            "lost supervision or lane",
        )
    checked = time_ns()
    require(
        collecting or checked < min(g["transfer_until"], g["stop"]),
        "lost supervision or lane",
    )
    require(checked < g["collect_until"], "expired authorization")
    return checked
