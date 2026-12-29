"""One dispatcher consumes external or delegated, signed responses.

The dispatcher holds only public decision keys. Directory pointers are hints. The
SQLite transaction determines which request and wave are current.
"""

import argparse
import json
import os
from pathlib import Path
from time import time_ns

from ..campaign import limit as clock_limit
from ..design import require
from ..evidence import read, unique
from ..journal import atomic, encode
from ..lineage import digest, fields, pins
from . import authority, budget, graph
from .transport import put


def request(c, offers, clock, now):
    """Use a stable open request until its progress changes or its deadline passes."""
    cut = c.cut()
    identity = digest(cut)
    phase = "recovery" if cut["assessment"] else "diagnosis"
    last = c.db.execute(
        "select * from requests order by sequence desc limit 1"
    ).fetchone()
    single = clock.get("profile") == authority.PROFILE
    if single:
        from . import policy

        permit, cap = policy.current(c.folder, clock, now)
        fields(c.config, clock=clock, evidence=digest(cap), slots=cap["slots"])
    reuse = (
        last
        and last["cut"] == identity
        and last["until_ns"] > now
        and last["state"] in ("pending", "approved")
    )
    if reuse:
        row = json.loads(last["body"])
        require(last["identity"] == digest(row), "changed request")
        if single:
            reuse = (
                row["proposed"].items() <= offers.items()
                and row["operands"]["approval"]["evidence"] == digest(cap)
                and row["scope"]["clock"] == clock
            )
            if reuse:
                live = policy.inputs(c, row, cap)
                policy.live_request(row, live["leases"], time_ns())
                require(
                    live == row["operands"] | {"leases": live["leases"]},
                    "changed proposal evidence",
                )
    if not reuse:
        sequence = 1 if last is None else last["sequence"] + 1
        limit = clock_limit(clock)
        if single:
            limit = min(limit, clock["hard_ns"], c.supervise_until, cap["expires_ns"])
            choices = policy.choose(
                offers, c.slots, cut, cap, permit, c.graph, now, limit
            )
            offers = {name: offer["key"] for name, offer in choices.items()}
            # This bounds the exchange. Each selected pair must independently
            # clear its own earlier service, collection and close deadlines.
            limit = min(limit, max(c.slots[k]["until_ns"] for k in offers))
        else:
            limit = min(limit, min(c.slots[k]["until_ns"] for k in offers))
        require(now < limit, "review window closed")
        scopes = {}
        if phase == "recovery":
            from ..recovery.store import Store

            store = Store(c.root, c.ns)
            for lane, key in offers.items():
                slot = c.slots[lane]
                seal = slot["releases"][c.graph[key]["member"]]
                scopes[lane] = store.get("releases/" + seal)["scope"]
        row = {
            "namespace": c.ns,
            "plan": c.plan_id,
            "code": c.version,
            "sequence": sequence,
            "cut": cut,
            "cut_id": identity,
            "slots": c.config["slots"],
            "proposed": offers,
            "scopes": scopes,
            "scope": {
                "namespace": c.ns,
                "clock": clock,
                "version": c.version,
                "stage": phase,
            },
            "created_ns": now,
            "request_until": limit,
        }
        if single:
            row["supervise_until"] = c.supervise_until
            row["operands"] = policy.inputs(c, row, cap)
        with c.db:
            c.db.execute(
                "update requests set state='superseded' where state in ('pending','approved')"
            )
            c.db.execute(
                "insert into requests values(?,?,?,?,?,?)",
                (sequence, identity, digest(row), encode(row), limit, "pending"),
            )
            c.log(
                "review requested", sequence=sequence, cut=identity, lanes=len(offers)
            )
    ref = digest(row)
    path = c.folder / "requests" / (ref + ".json")
    put(path, encode(row))
    pointer = c.folder / "pending.json"
    tip = {"sequence": row["sequence"], "request": ref}
    if not pointer.exists() or read(pointer) != tip:
        atomic(pointer, encode(tip))
    return row


def prepare(row, terms):
    """Build a statement from a subset of the original proposed pairs."""
    keys = ("namespace", "plan", "code", "sequence", "cut", "cut_id", "slots", "scope")
    doc = {k: row[k] for k in keys}
    require(not set(doc) & terms.keys(), "terms changed request")
    fields(terms, approved=True, units="ns", purpose="wave")
    require(
        row["created_ns"]
        <= terms["issued_ns"]
        < terms["expires_ns"]
        <= row["request_until"],
        "response window",
    )
    wave = terms["wave"]
    require(
        wave and all(row["proposed"].get(l) == v["key"] for l, v in wave.items()),
        "unrequested assignment",
    )
    doc.update(terms)
    doc.update(
        request=digest(row),
        scopes={l: s for l, s in row["scopes"].items() if l in wave},
    )
    return doc


def deliver(folder, file, signature):
    """Install detached input before publishing the response pointer. Safe to repeat."""
    return install(folder, file.read_bytes(), signature.read_bytes())


def install(folder, raw, sig):
    doc = json.loads(raw, object_pairs_hook=unique)
    pins(doc["request"])
    pin = digest(doc)
    authority.verify(folder, "decisions/" + pin, raw, sig)
    base = folder / "decisions" / pin
    put(base.with_suffix(".json"), raw)
    put(base.with_suffix(".sig"), sig)
    put(folder / "responses" / (doc["request"] + ".json"), encode({"identity": pin}))
    return pin


def admit(c, offers, clock, now):
    row = request(c, offers, clock, now)
    ref = digest(row)
    path = c.folder / "responses" / (ref + ".json")
    if not path.exists():
        if clock.get("profile") == authority.PROFILE:
            from . import policy

            policy.submit(c, row)
        return None
    pin = read(path)["identity"]
    pins(pin)
    doc = budget.approved(c.folder, "decisions/" + pin)
    fields(doc, request=ref)
    fields(doc, namespace=c.ns, code=c.version, plan=c.plan_id)
    terms = {
        k: v
        for k, v in doc.items()
        if k
        not in (
            "namespace",
            "plan",
            "code",
            "sequence",
            "cut",
            "cut_id",
            "slots",
            "scope",
            "scopes",
            "request",
        )
    }
    require(
        prepare(row, terms) == doc and row["scope"]["clock"] == clock,
        "conflicting response",
    )
    sequence = row["sequence"]
    if now >= doc["expires_ns"] or any(
        o["stop"] <= now + doc["reserve_ns"] for o in doc["wave"].values()
    ):
        with c.db:
            c.db.execute(
                "update requests set state='expired' where sequence=?", (sequence,)
            )
            c.log("review expired", sequence=sequence, decision=pin)
        return None
    doc = budget._recompute(pin, budget.encode_json(doc), c.ns)
    if clock.get("profile") == authority.PROFILE:
        from . import policy

        now = time_ns()
        if not policy.usable(doc, now, c.supervise_until):
            raise policy.Replan("approval no longer fits dispatch supervision")
    budget.fresh(doc, now, digest(c.cut()))
    with c.db:
        previous = c.db.execute(
            "select identity from approvals where sequence=?", (sequence,)
        ).fetchone()
        if not previous:
            c.db.execute(
                "insert into approvals values(?,?,?)", (sequence, pin, encode(doc))
            )
            c.db.execute(
                "update requests set state='approved',until_ns=? where sequence=?",
                (doc["expires_ns"], sequence),
            )
            c.log(
                "review accepted",
                sequence=sequence,
                decision=pin,
                wait_ns=now - row["created_ns"],
                profile=clock.get("profile", "external"),
                reason=doc.get("reason"),
                remaining_ns=doc.get("remaining_ns"),
                fit=doc.get("fit"),
            )
        else:
            require(previous[0] == pin, "conflicting decision")
    return doc


def valid_issue(c, g, now):
    """Check a standing local claim or the exact additions to an earlier wave."""
    if "standing" in g:
        from . import standing

        return standing.check(c, g, now)
    row = c.db.execute(
        """select a.identity,a.manifest,r.state from approvals a
        join requests r on r.sequence=a.sequence where a.sequence=?
        and a.sequence=(select max(sequence) from requests)""",
        (g["sequence"],),
    ).fetchone()
    require(
        row
        and row["state"] == "approved"
        and row["identity"] == g.get("authority", g["decision"]),
        "superseded issue",
    )
    doc = json.loads(row["manifest"])
    require(
        digest(doc) == g.get("authority", g["decision"])
        and doc["slots"] == c.slots
        and c.row()["mode"] == "running",
        "assignment identity",
    )
    if doc.get("profile") == authority.PROFILE:
        from . import policy

        permit, cap = policy.current(c.folder, doc["scope"]["clock"], now)
        from . import extension

        fields(doc, evidence=digest(cap), **extension.binding(c.folder, permit))
        fields(c.config, slots=cap["slots"], evidence=digest(cap))
        require(
            doc["admissions"].items() <= cap["admissions"].items(),
            "changed admission authority",
        )
        require(c.present(g["lane"], now), "lost live placement")
        now = time_ns()
        require(now < cap["expires_ns"], "lost placement protection")
        offer = doc["wave"][g["lane"]]
        limits = cap["windows"][g["task"]["profile"]]
        require(
            offer["work_ns"] <= limits["work_ns"]
            and offer["collection_ns"] <= limits["collection_ns"]
            and offer.get("transfer_ns") == limits.get("transfer_ns"),
            "profile ceiling changed",
        )
        if g["task"]["exclusive"]:
            fields(doc["scopes"][g["lane"]], affinity=[g["cpu"]])
        else:
            require(
                g["admission"] == cap["admissions"][g["task"]["member"]],
                "changed admission",
            )
    offer = doc["wave"][g["lane"]]
    require(
        offer["key"] == g["task"]["key"]
        and offer["stop"] == g["stop"]
        and now < min(g["stop"], c.slots[g["lane"]]["until_ns"]),
        "invalid or expired reservation",
    )
    if now + doc["reserve_ns"] >= g["stop"]:
        if doc.get("profile") == authority.PROFILE and "generation" not in g:
            raise policy.Replan("insufficient remaining dispatch window")
        raise ValueError("reservation expired")
    before = doc["cut"]
    live = c.cut()
    for k in (
        "done",
        "assessment",
        "capacity",
        "attempt_costs",
        "observations",
        "failed",
        "intrinsic",
        "retained",
    ):
        require(live[k] == before[k], "cut changed during wave")
    for k, r in before["reservations"].items():
        require(live["reservations"].get(k) == r, "active owner changed")
    for k, r in live["reservations"].items():
        if k not in before["running"]:
            require(
                r["decision"] == g.get("authority", g["decision"])
                and doc["wave"][live["running"][k]]["key"] == k,
                "foreign reservation",
            )
    own = {
        json.loads(r[0])["token"]
        for r in c.db.execute("select grant from attempts where ended is null")
        if json.loads(r[0]).get("sequence") == g["sequence"]
    }

    def external_failures(row):
        return [v for v in row["io_failures"] if v[0] not in own]

    require(
        external_failures(live) == external_failures(before), "changed transfer costs"
    )
    for k in ("partial", "replacements"):
        require(
            {
                name: value
                for name, value in live[k].items()
                if name not in live["running"]
            }
            == {
                name: value
                for name, value in before[k].items()
                if name not in live["running"]
            },
            "changed pending work",
        )
    if "bounded" not in doc:
        task = c.graph[offer["key"]]
        slot = c.slots[g["lane"]]
        groups = next(
            budget.segments(
                task, slot, before["partial"].get(task["key"], task["groups"])
            )
        )
        obs = budget.route(task, slot, groups)
        worker = budget.scale(
            obs["elapsed_ns"] - obs["ns"]["transfer"] - obs["ns"]["verification"],
            obs,
            True,
        )
        require(
            now + doc["reserve_ns"] + worker <= g["stop"],
            "insufficient service after transfer",
        )
    if doc.get("profile") == authority.PROFILE:
        now = time_ns()
        # Preparation already consumed part of the one signed delivery
        # allowance. Rechecking placement cannot restart that allowance.
        cutoff = g["transfer_until"]
        saved = c.db.execute(
            "select * from delivery where sequence=? and lane=?",
            (g["sequence"], g["lane"]),
        ).fetchone()
        require(
            saved
            and saved["decision"] == row["identity"]
            and saved["cutoff_ns"] == cutoff
            and doc["issued_ns"] <= saved["opened_ns"] <= now
            and now < cutoff <= offer["stop"] - doc["reserve_ns"]
            and (
                "transfer_ns" not in offer
                or cutoff == saved["opened_ns"] + offer["transfer_ns"]
            )
            and all(
                k == g["task"]["key"]
                or r["collect_until"] <= now
                or cutoff <= r["stop"]
                for k, r in live["reservations"].items()
            ),
            "controller transfer deadline",
        )
    budget.fresh(doc, now, g["cut_id"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "deliver", "simulate"))
    parser.add_argument("--private", type=Path)
    for k in ("request", "terms", "response", "signature"):
        parser.add_argument("--" + k, type=Path)
    a = parser.parse_args()
    os.umask(0o077)
    if a.action == "simulate":
        from .simulation import simulate

        print(json.dumps(simulate(a.private), indent=2))
    elif a.action == "prepare":
        row = read(a.request)
        doc = prepare(row, read(a.terms))
        jobs = graph.compile_plan(doc["namespace"] == "development")
        budget.validate(doc, jobs, doc["namespace"], draft=True)
        atomic(a.response, encode(doc), new=True)
        print(digest(doc))
    else:
        from ..journal import private_dir

        print(deliver(private_dir(a.private) / "fleet", a.response, a.signature))


if __name__ == "__main__":
    main()
