"""Bounded N03 grants under an operator capacity and a policy-signed lane set."""

import json
from time import time_ns

from .. import campaign
from ..design import require
from ..lineage import digest, fields, pins
from . import authority, budget, graph, storage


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
        and cap["pricing"] == "diagnosis"
        and spec["revocation"] == "policy-and-local"
        and budget.natural(spec["renew_ns"])
        and spec["renew_ns"] <= permit["max_lease_ns"],
        "standing boundaries",
    )
    for k in ("bytes", "memory", "depth", "reserve"):
        require(budget.natural(spec["capture"][k]), "unbounded capture")
    jobs = graph.compile_plan()
    for slot in cap["slots"].values():
        require(
            slot.get("allowed") and len(set(slot["allowed"])) == len(slot["allowed"]),
            "explicit task set required",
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
        config == policy._lanes(permit, proof, cap), "different delegated placement"
    )
    return cap["standing"] | {
        "capacity": cap,
        "identity": digest(config),
        "permit": permit,
    }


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
    # The policy window depends on open reservations only. Avoid the historical done map.
    require(
        not c.row()["assessment"]
        and not c.db.execute(
            "select 1 from tasks where state in ('failed','unresolved') limit 1"
        ).fetchone(),
        "scientific stop or changed phase",
    )
    return {
        "failed": [],
        "intrinsic": [],
        "assessment": None,
        "reservations": {
            k: json.loads(raw)
            for k, raw in c.db.execute(
                "select token,grant from attempts where ended is null"
            )
        },
    }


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
    pin = identity or digest(lanes)
    pins(pin, g["cut_id"])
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
        chunk=s.get("chunk"),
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
    require(auth and not (job.parent.parent / "stop").exists(), "revoked lane")
    verify(g, lanes, auth["capacity"], time_ns(), identity=auth["identity"])


def check(c, g, now, *, collecting=False):
    from .controller import _placement

    cap = current(c, now)
    t = g["task"]
    key = t["key"]
    lane = g["lane"]
    verify(
        g, c.config, cap, now, collecting=collecting, identity=c.standing["identity"]
    )
    actual = c.db.execute(
        "select state,generation,remaining from tasks where id=?", (key,)
    ).fetchone()
    fields(t, **{k: v for k, v in c.graph[key].items() if k != "groups"})
    remaining = json.loads(actual["remaining"])
    require(
        t["groups"]
        == (remaining if t["family"] == "isolated" else c.graph[key]["groups"])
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
            and time_ns() < min(g["transfer_until"], g["stop"])
            and g["collect_until"] < c.supervise_until,
            "lost supervision or lane",
        )
    require(
        time_ns() < min(g["collect_until"], c.standing["renewed_until"]),
        "expired authorization",
    )
