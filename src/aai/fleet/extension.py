"""Ordered executable releases and independently signed diagnostic placements.

The activation and scientific clock remain byte-identical. An operator proposal
and a distinct policy receipt bind an additional, forward-only ledger epoch.
No reader can use the certificate to reinterpret an earlier grant.
"""

import fcntl
import json
import os
import sqlite3
from contextlib import closing
from functools import lru_cache
from pathlib import Path
from time import time_ns
from types import SimpleNamespace

from ..design import require
from ..evidence import unique
from ..journal import Journal, encode, sync_directory
from ..lineage import digest, fields, pins
from . import authority, budget, expansion, legacy, storage

FILE = "operating.json"
GIB = 1 << 30
MAX_AGE = 300 * 10**9
# Only release plumbing and detached diagnostic readback can change.
OPERATIONS = frozenset(
    f"fleet/{name}.py"
    for name in (
        "authority",
        "budget",
        "capture",
        "continuation",
        "controller",
        "deadline",
        "extension",
        "expansion",
        "policy",
        "physical",
        "review",
        "standing",
        "transport",
        "verification",
        "readback_cache",
    )
)


# The plan compiler is outside OPERATIONS. Allow exactly the reviewed provider
# predicate in reason(), never an arbitrary change to graph construction.
_GATE = "fleet/graph.py"
_GATE_FROM = "e040e345b1178cb918d315d25a1a1e8b9a71f6384e0bc41a9055867fd95384ba"
_GATE_TO = "1fa42053ae4d4524a85ea59bfea1158448a6b01c552fce661a322e1d09b32aaa"


def present(folder):
    path = folder / FILE
    require(
        not path.is_symlink() and (not path.exists() or path.is_file()),
        "redirected release certificate",
    )
    return path.is_file()


def compare_sources(permit, before):
    """Both full release identities use the unchanged scientific producer."""
    current = budget.sources()
    producer = budget.producer()
    require(digest([producer, before]) == permit["code"], "different original source")
    changes = {
        k: before.get(k)
        for k in current.keys() | before.keys()
        if before.get(k) != current.get(k)
    }
    require(
        changes.keys() - {_GATE} <= OPERATIONS
        and (
            _GATE not in changes
            or (before.get(_GATE), current.get(_GATE)) == (_GATE_FROM, _GATE_TO)
        )
        and "fleet/extension.py" in changes,
        "nonoperational release change",
    )
    return {
        "code": digest([producer, current]),
        "producer": producer,
        "previous": changes,
    }


def check_release(permit, proposal):
    current = budget.sources()
    before = current.copy()
    for name, old in proposal["previous"].items():
        if old is None:
            del before[name]
        else:
            before[name] = old
    fields(proposal, **compare_sources(permit, before))


def boundary(db, keys, previous, *, phase="au", parent=None, successor=None):
    """Seal the actual paused ledger, including negative dispositions and partial prefixes."""
    row = db.execute(
        "select mode,namespace,code,assessment,start from control"
    ).fetchone()
    require(
        tuple(row[:4]) == ("paused", "production", previous, None), "wrong boundary"
    )
    require(
        len(keys) == 22
        and len(set(keys)) == 22
        and not db.execute("select 1 from attempts where ended is null").fetchone()
        and not db.execute(
            "select 1 from requests where state in ('pending','approved')"
        ).fetchone()
        and not db.execute("""select 1 from handoff left join attempts using(token)
                                where ended is null""").fetchone()
        and not db.execute("""select 1 from captures left join attempts using(token)
                                where ended is null or status='captured'""").fetchone()
        and not db.execute(
            "select 1 from tasks where state not in ('accepted','ready','waiting')"
        ).fetchone(),
        "open claims or unresolved control",
    )
    accepted = {k for (k,) in db.execute("select id from tasks where state='accepted'")}
    require(
        phase in ("ax", "au", "ordinary", "growth", "expand"), "unknown placement phase"
    )
    completed = len(set(keys) & accepted)
    if phase == "ax":
        require(completed < len(keys) and parent is None, "expired AX split")
    elif phase not in ("growth", "expand"):
        require(completed == len(keys), "incomplete partition")
    require(phase != "expand" or parent is not None, "missing operating parent")
    names = {
        r[0] for r in db.execute("select name from sqlite_master where type='table'")
    }
    require(
        "continuation" in names
        and "retired" not in names
        and ("operating" in names) == (parent is not None),
        "wrong predecessor generation",
    )
    if parent is not None:
        check_epoch(db, parent)
        require(
            db.execute(
                "select published from operating order by id desc limit 1"
            ).fetchone()[0]
            == 1,
            "unpublished parent",
        )
        require(phase in ("au", "growth", "expand"), "repeated executable release")
    initial = db.execute(
        "select body from allocation where id='installation'"
    ).fetchone()
    require(initial is not None, "missing allocation origin")
    through = json.loads(initial[0], object_pairs_hook=unique)["through"]
    require(
        type(through) is int
        and 0 <= through <= db.execute("select count(*) from attempts").fetchone()[0]
        and not db.execute(
            """select 1 from attempts a left join allocation p on p.id=a.token
           where a.rowid>? and p.id is null limit 1""",
            (through,),
        ).fetchone(),
        "unsettled transfer",
    )
    cut = legacy._tables(db)
    for name in ("allocation", "captures", "continuation"):
        cut[name] = legacy.row_seal(db.execute(f"select * from {name} order by rowid"))
    (transition,) = db.execute(
        "select identity from continuation where id=1"
    ).fetchone()
    pins(transition)
    count, maximum = db.execute("select count(*),max(rowid) from attempts").fetchone()
    require(count and count == maximum, "noncontiguous attempt archive")
    # A same-code addition, rotation or resize preserves every interval.
    # A distinct SLICES publication requires a separate post-rotation cut.
    upgrade = parent["epoch"].get("upgrade") if parent else None
    replacing = upgrade and successor is not None and successor != previous
    if replacing:
        require(
            phase == "expand"
            and completed == parent["epoch"]["completed"] == 22
            and "earlier" not in upgrade
            and parent["code"] == previous,
            "unsupported release boundary",
        )
    if phase == "expand" and (upgrade is None or replacing):
        upgrade = {
            **({"earlier": upgrade} if replacing else {}),
            "previous": previous,
            "row": count + 1,
            "generation": parent["epoch"]["generation"] + 1,
        }
    return {
        **({"upgrade": upgrade} if upgrade else {}),
        "ledger": digest(cut),
        "attempts": cut["attempts"],
        "transition": transition,
        "first_row": count + 1,
        "generation": 1 if parent is None else parent["epoch"]["generation"] + 1,
        "release_row": count + 1 if parent is None else parent["epoch"]["release_row"],
        "phase": phase,
        "completed": completed,
        "parent": None if parent is None else digest(parent),
        "partition": digest(sorted(keys)),
        "cursor": db.execute("select max(seq) from events").fetchone()[0],
    }


def ceiling(measurement):
    """Round down the lesser of the bounding samples, never extrapolate free blocks."""
    x = measurement
    require(
        set(x)
        == {
            "at",
            "end",
            "boot",
            "device",
            "owned",
            "outside",
            "free",
            "free_before",
            "inventory",
            "protected",
            "reserve",
        }
        and all(
            type(x[k]) is int and x[k] > 0 for k in x if k not in ("boot", "inventory")
        )
        and x["at"] <= x["end"]
        and x["end"] - x["at"] <= MAX_AGE
        and x["protected"] >= 10 * GIB + (64 << 20)
        and x["reserve"] >= GIB // 2,
        "incomplete volume evidence",
    )
    pins(x["boot"], x["inventory"])
    free = min(x["free"], x["free_before"])
    require(free > x["protected"] + x["reserve"], "insufficient physical protection")
    return (x["owned"] + x["outside"] + free) // GIB * GIB


def measurement(row, protected, reserve):
    """Consume the complete, disjoint, boot-checked inventory from the volume issuer."""
    require(
        row["key"] == "controller"
        and len(row["primary"]) == 1
        and {"private", "history", "policy", "ingress", "reader"} <= row["prior"].keys()
        and row["ledger"]["control.sqlite"] > 0
        and not row["skips"]
        and not row["disappeared"]
        and not row.get("temps")
        and not row["primary"].keys() & row["prior"].keys()
        and row["allocated"].keys() == row["primary"].keys() | row["prior"].keys()
        and all(type(v) is int and v >= 0 for v in row["allocated"].values())
        and row["owned"] == sum(row["allocated"][k] for k in row["primary"])
        and row["outside"] == sum(row["allocated"][k] for k in row["prior"]),
        "incomplete or overlapping volume",
    )
    # Both predecessor increments were relative to the same original inventory.
    # Release the duplicate protection only after the disjoint roots cover each.
    docs = row["original"]
    require(
        set(docs) == {"dual", "expand", "priced22"}
        and set(row["prior"]) - {"software", "delegation"}
        == {
            "private",
            "history",
            "policy",
            "ingress",
            "reader",
            "old",
            "middle",
            "cut",
        },
        "missing volume roots or history",
    )
    first = docs["dual"]["initial"]
    last = docs["priced22"]
    for evidence in docs.values():
        pins(evidence["pin"])
        initial = evidence["initial"]
        fields(
            initial,
            history=first["history"],
            private=initial["allocated"] - first["history"],
        )
        fields(evidence, protection=10 * GIB)
    a = docs["expand"]["initial"]["allocated"] - first["allocated"]
    b = (
        max(last["measured"], last["initial"]["allocated"] + last["margin"])
        - first["allocated"]
    )
    allocated = row["allocated"]
    require(
        min(a, b, last["margin"]) > 0
        and row["limit"]["initial"] == first["allocated"]
        and row["limit"]["protected"] in (protected, protected + a + b)
        and allocated["private"] >= first["private"] + a + b
        and allocated["history"] >= first["history"]
        and allocated["policy"] + allocated["ingress"] >= last["margin"],
        "uncovered predecessor allocation",
    )
    return {
        k: row[k]
        for k in (
            "at",
            "end",
            "boot",
            "device",
            "owned",
            "outside",
            "free",
            "free_before",
        )
    } | {"inventory": digest(row), "protected": protected, "reserve": reserve}


def _intervals(epoch):
    """Oldest first. Empty generations share a boundary but retain their code."""
    u = epoch.get("upgrade")
    if not u:
        return ()
    return (u["earlier"], u) if "earlier" in u else (u,)


def _check_lineage(p):
    e = p["epoch"]
    steps = _intervals(e)
    require(
        isinstance(p["expansion"], dict) and p["expansion"] and steps,
        "missing release roster",
    )
    if len(steps) == 2:
        require(
            e["completed"] == 22
            and any(h["host"]["provider"] == "slices" for h in p["expansion"].values()),
            "missing SLICES scope",
        )
    seen = {p["code"], p["predecessor"]}
    generation, first = 1, e["release_row"]
    for index, u in enumerate(steps):
        pins(u["previous"])
        require(
            set(u)
            == {"previous", "row", "generation"} | ({"earlier"} if index else set())
            and type(u["generation"]) is int
            and type(u["row"]) is int
            and generation < u["generation"] <= e["generation"]
            and first <= u["row"] <= e["first_row"]
            and (
                u["generation"] != e["generation"]
                or (e["phase"] == "expand" and u["row"] == e["first_row"])
            )
            and u["previous"] not in seen,
            "invalid release lineage",
        )
        seen.add(u["previous"])
        generation, first = u["generation"], u["row"]


def validate(permit, proposal):
    """Validate the fixed scope independently of today’s wall clock."""
    p = proposal
    require(
        set(p) - {"expansion"}
        == {
            "purpose",
            "activation",
            "run",
            "plan",
            "namespace",
            "clock",
            "controller",
            "binding",
            "prior",
            "capacity",
            "epoch",
            "volume",
            "previous_limit",
            "limit",
            "code",
            "producer",
            "previous",
            "predecessor",
            "expires_ns",
            "issued_ns",
            "enrollment",
            "paid",
        },
        "unknown operating terms",
    )
    fields(
        p,
        purpose="n03-operating-extension-v1",
        paid=False,
        namespace="production",
        activation=digest(permit),
        run=permit["run"],
        plan=permit["plan"],
        predecessor=permit["code"],
        controller=permit["google_controller"],
        expires_ns=permit["hard_ns"],
    )
    authority.check_clock(p["clock"], permit)
    e, x = p["epoch"], p["volume"]
    require(
        e["phase"] in ("ax", "au", "ordinary", "growth", "expand")
        and type(e["generation"]) is int
        and e["generation"] >= 1
        and type(e["completed"]) is int
        and 0 <= e["completed"] <= 22
        and type(e["release_row"]) is int
        and 1 <= e["release_row"] <= e["first_row"],
        "invalid epoch",
    )
    if e["generation"] == 1:
        require(
            e["parent"] is None
            and e["release_row"] == e["first_row"]
            and e["phase"] != "growth",
            "initial epoch",
        )
    else:
        pins(e["parent"])
        require(e["phase"] in ("au", "growth", "expand"), "invalid placement successor")
    require(
        ("upgrade" in e) == ("expansion" in p)
        and (e["phase"] != "expand" or "upgrade" in e),
        "unbound expansion",
    )
    if "upgrade" in e:
        _check_lineage(p)
    require(
        (_GATE in p["previous"]) == ("earlier" in e.get("upgrade", {}))
        and p["previous"].get(_GATE, _GATE_FROM) == _GATE_FROM,
        "unbound provider gate",
    )
    if e["phase"] not in ("growth", "expand"):
        require(
            (e["completed"] == 22) == (e["phase"] != "ax"),
            "changed partition completion",
        )
    require(
        set(e) - {"upgrade"}
        == {
            "generation",
            "parent",
            "release_row",
            "completed",
            "phase",
            "ledger",
            "attempts",
            "transition",
            "partition",
            "cursor",
            "first_row",
        },
        "epoch fields",
    )
    pins(
        p["code"],
        p["producer"],
        p["binding"],
        p["prior"],
        p["capacity"],
        p["enrollment"],
        e["ledger"],
        e["attempts"],
        e["transition"],
        e["partition"],
    )
    fields(x, boot=p["controller"]["boot"])
    limit = permit["hosts"][authority.role(permit, "controller")]["storage"]
    if e["generation"] == 1:
        fields(p, previous_limit=limit)
    else:
        require(limit < p["previous_limit"], "unknown prior cap")
    require(
        p["code"] != p["predecessor"]
        and p["previous"].keys() - {_GATE} <= OPERATIONS
        and "fleet/extension.py" in p["previous"]
        and all(
            type(v) is int and v > 0
            for v in (p["limit"], p["issued_ns"], e["first_row"], e["cursor"])
        )
        and limit < p["limit"] <= ceiling(x)
        and x["owned"] + x["outside"] + x["protected"] + x["reserve"] <= p["limit"]
        and p["clock"]["start_ns"]
        <= x["at"]
        <= x["end"]
        <= p["issued_ns"]
        < min(p["expires_ns"], x["at"] + MAX_AGE),
        "operating scope or volume",
    )


def approval(proposal):
    return {
        "purpose": "n03-operating-acceptance-v1",
        "approved": True,
        "paid": False,
        "allocation": digest(proposal),
        "run": proposal["run"],
        "code": proposal["code"],
        "activation": proposal["activation"],
        "ledger": proposal["epoch"]["ledger"],
    }


def _operator(operator, permit, packet):
    proposal = packet["proposal"]
    budget.verify_bytes(operator, encode(proposal), bytes.fromhex(packet["operator"]))
    validate(permit, proposal)
    return proposal


@lru_cache(maxsize=4)
def _verified(raw, operator, policy, activation):
    # The cache key contains all signed bytes and both out-of-band public keys.
    doc = json.loads(raw, object_pairs_hook=unique)
    require(set(doc) == {"proposal", "operator", "policy"}, "incomplete certificate")
    permit = json.loads(activation, object_pairs_hook=unique)
    proposal = _operator(operator, permit, doc)
    budget.verify_bytes(
        policy, encode(approval(proposal)), bytes.fromhex(doc["policy"])
    )
    return proposal


def read(folder, permit):
    require(present(folder), "missing operating extension")
    proposal = _verified(
        (folder / FILE).read_bytes(),
        (folder / "operator.pem").read_bytes(),
        (folder / "policy.pem").read_bytes(),
        encode(permit),
    )
    # Do not let a caller mutate the verification cache.
    return json.loads(encode(proposal))


def binding(folder, permit):
    result = authority.binding(permit)
    if folder is not None and present(folder):
        proposal = read(folder, permit)
        result.update(code=proposal["code"], allocation=digest(proposal))
    return result


def capacity(p, doc):
    """Bind the exact N03 envelope and retain all later settlement charges."""
    fields(doc, code=p["code"], allocation=digest(p))
    fields(doc.get("scope", doc), clock=p["clock"])
    x = p["volume"]
    if doc["purpose"] == "capacity":
        fields(doc, binding=p["binding"])
        require(
            p["issued_ns"] <= doc["issued_ns"] < doc["expires_ns"] <= p["expires_ns"],
            "backdated or extended capacity",
        )
        if "standing" in doc:
            fields(doc, expires_ns=p["expires_ns"])
            spec = doc["standing"]
            require(
                spec["outside"]["controller"] >= x["outside"]
                and spec["capture"]["reserve"] >= x["reserve"]
                and not spec.get("retain"),
                "changed coverage or retained old grants",
            )
            fields(doc, enrollment=p["enrollment"])
            require(
                digest({k: v for k, v in doc.items() if k != "allocation"})
                == p["capacity"],
                "different initial placement",
            )
        else:
            require(
                doc["pricing"] == "bounded"
                and "settlement" in doc["storage"]["controller"],
                "unsettled successor storage",
            )
    terms = doc["storage"]["controller"]
    require(
        type(terms["limit"]) is int
        and terms["limit"] <= p["limit"]
        and terms["protected"] >= x["protected"],
        "unfunded operating limit",
    )
    if doc["purpose"] == "wave":
        require("settlement" in terms, "missing drained baseline")
        storage.recovery_balance(doc)
    if "settlement" in terms:
        sample = terms["settlement"]["volumes"]["controller"]
        require(
            terms["initial"] >= sample["allocated"]
            and terms["limit"] <= sample["allocated"] + sample["free"]
            and p["issued_ns"] <= terms["settlement"]["at"] <= doc["issued_ns"],
            "stale settlement",
        )


def scoped(folder, permit, doc):
    """Return a storage ceiling for this document only, never a modified activation."""
    if "allocation" not in doc:
        require(folder is None or not present(folder), "missing extension binding")
        return None
    proposal = read(folder, permit)
    capacity(proposal, doc)
    return proposal["limit"]


def _live(db, database, permit, p, keys, now, parent=None):
    authority.controller_ledger(permit, database)
    require(
        p["issued_ns"]
        <= now
        < min(p["volume"]["at"] + MAX_AGE, p["expires_ns"] - permit["close_ns"]),
        "stale operating measurement",
    )
    require(
        boundary(
            db,
            keys,
            parent["code"] if parent else p["predecessor"],
            phase=p["epoch"]["phase"],
            parent=parent,
            successor=p["code"],
        )
        == p["epoch"],
        "changed operating cut",
    )
    x = p["volume"]
    free = storage.available(database)
    require(
        database.stat().st_dev == x["device"]
        and p["limit"] <= x["owned"] + x["outside"] + free
        and free >= x["protected"] + x["reserve"],
        "changed ledger capacity",
    )


def _pair(old):
    """Derive both slots from the signed numerical split and physical host."""
    from . import numerics

    slots = old["slots"]
    (special,) = (
        k for k, s in slots.items() if set(s["members"]) == {numerics.COMPATIBLE}
    )
    (sibling,) = (
        k
        for k, s in slots.items()
        if k != special and s["boot"] == slots[special]["boot"]
    )
    return special, sibling


def _keys():
    from . import graph, numerics

    keys = [
        k for k, t in graph.compile_plan().items() if t["member"] == numerics.COMPATIBLE
    ]
    require(len(keys) == 22, "unexpected special cohort")
    return keys


def _split(old):
    from . import numerics

    return any(numerics.COMPATIBLE in s["members"] for s in old["slots"].values())


def _partition(db, old, candidate, trial):
    """Retain the complete split until the real paired qualification exists."""
    keys = _keys()
    split = _split(old)
    if split:
        special, sibling = _pair(old)
        require(
            set(keys) == set(old["slots"][special]["allowed"]),
            "wrong special membership",
        )
    if trial == {"phase": "ax"}:
        require(split and _split(candidate), "missing numerical role")
        return "ax"
    if trial.get("phase") == "expand":
        require(
            set(trial) == {"phase", "expansion"}
            and "allocation" in old
            and split == _split(candidate),
            "invalid enrollment boundary",
        )
        return "expand"
    if trial == {"phase": "growth"}:
        require(
            "allocation" in old and split == _split(candidate),
            "different growth placement",
        )
        return "growth"
    if not split:
        require(
            "allocation" not in old and not _split(candidate),
            "replayed ordinary transition",
        )
        pair = [
            k for k, v in old["slots"].items() if v["boot"] == trial["host"]["boot"]
        ]
        require(len(pair) == 2, "ordinary predecessor pair")
        special, sibling = pair
    rows = []
    for key in keys:
        row = db.execute(
            """select generation,ended,receipt,output from tasks
                join attempts using(id,generation) where id=? and state='accepted'
                and status='accepted'""",
            (key,),
        ).fetchone()
        require(row is not None and all(row), "unconfirmed retired position")
        gen, end, receipt, output = row
        rows.append(
            [
                key,
                gen,
                end,
                digest(json.loads(receipt, object_pairs_hook=unique)),
                digest(json.loads(output, object_pairs_hook=unique)),
            ]
        )
    fields(
        trial,
        complete=True,
        ordinary=True,
        release=old["code"],
        admissions=digest(old["admissions"]),
    )
    fields(trial["ax_credit"], count=len(keys), credit=digest(rows))
    fields(trial["host"], boot=old["slots"][special]["boot"])
    for name in (special, sibling):
        fields(candidate["slots"][name]["trial"], qualification=digest(trial))
    return "au" if split else "ordinary"


def _ledger_root(database, primary):
    """The delegated UID can see only a read-only bind of the original file."""
    if database == primary / "fleet/control.sqlite":
        return True
    if database.name != "control.sqlite" or database.parent.name != "ledger-ro":
        return False
    source = str(primary / "fleet/control.sqlite")
    rows = [
        row.split() for row in Path("/proc/self/mountinfo").read_text().splitlines()
    ]
    return any(
        r[3] == source and r[4] == str(database) and "ro" in r[5].split(",")
        for r in rows
    )


def _growth_disk(permit, host, request, row):
    """Match the enrolled controller or the separately witnessed cold medium."""
    controller = permit["hosts"][authority.role(permit, "controller")]["gce_pd"]
    if host == "18":
        disk = controller
    else:
        require(host == "15", "unregistered growth target")
        role = authority.role(permit, "restore")
        history = row["history"]
        disk = history["binding"]
        fields(request, role=role, evidence=digest(history))
        fields(history, device=authority.gce_disk(disk), other_mounts=False)
        pins(history["boot"])
        require(
            disk["volume"] != controller["volume"]
            and disk["witness"] != controller["witness"]
            and history["boot"] != permit["google_controller"]["boot"]
            and permit["hosts"][role].get("gce_pd", disk) == disk
            and type(request["after"]) is int
            and type(request["storage"]) is int
            and permit["hosts"][role]["storage"]
            <= request["storage"]
            <= request["after"] * GIB,
            "changed or overlapping restore medium",
        )
    fields(request, volume=disk["volume"], witness=disk["witness"])


def inspect(folder, database, permit, packet, now, inventory, candidate, trial):
    """Independent policy-side verification before the original placement is replaced."""
    require(not (folder / "revoked").exists(), "late extension")
    require(set(packet) == {"proposal", "operator"}, "unexpected operator input")
    p = _operator((folder / "operator.pem").read_bytes(), permit, packet)
    x = p["volume"]
    require(
        measurement(inventory, x["protected"], x["reserve"]) == x
        and _ledger_root(database, Path(next(iter(inventory["primary"].values()))))
        and inventory["device"] == database.stat().st_dev,
        "changed inventory",
    )
    capacity(p, candidate)
    if p["epoch"]["phase"] == "growth":
        require("volume_growth" in inventory, "missing device reattestation")
        growth = inventory["volume_growth"]
        intent = growth["intent"]
        budget.verify_bytes(
            (folder / "operator.pem").read_bytes(),
            encode(intent),
            bytes.fromhex(growth["signature"]),
        )
        fields(
            intent,
            purpose="aai-boot-size-v1",
            previous=p["epoch"]["parent"],
            activation=p["activation"],
            approved=True,
            paid=False,
            until_ns=p["expires_ns"],
        )
        pins(intent["funding"], intent["permission"])
        require(
            set(intent["targets"]) in ({"18"}, {"18", "15"})
            and intent["targets"].keys() == growth["measurement"].keys()
            and p["epoch"]["completed"] == 22,
            "invalid expansion scope",
        )
        for host, request in intent["targets"].items():
            row = growth["measurement"][host]
            _growth_disk(permit, host, request, row)
            fields(
                row,
                stop_verified=True,
                state="RUNNING" if host == "18" else "TERMINATED",
            )
            pins(row["stop"], row["provider"])
            require(
                type(request["before"]) is int
                and type(request["after"]) is int
                and request["after"] > request["before"] > 0
                and request["after"] <= row["ssd_used"] <= row["ssd_quota"]
                and 0
                < intent["issued_ns"]
                <= row["at"]
                <= p["issued_ns"]
                < row["at"] + MAX_AGE,
                "unqualified disk growth",
            )
        witness = growth["measurement"]["18"]
        fields(witness["after"], device=x["device"], boot=x["boot"])
        require(
            intent["targets"]["18"]["storage"] == p["limit"]
            and witness["before"]["fs"] < witness["after"]["fs"]
            and p["limit"]
            <= min(
                witness["after"]["fs"],
                x["owned"] + x["outside"] + witness["after"]["free"],
            ),
            "unmeasured capacity",
        )
    proof = budget.approved(folder, "binding")
    old = budget.approved(folder, "lanes")
    parent = read(folder, permit) if present(folder) else None
    fields(
        old,
        code=parent["code"] if parent else p["predecessor"],
        clock=p["clock"],
        enrollment=p["enrollment"],
    )
    fields(p, prior=digest(old), binding=digest(proof))
    check_release(permit, p)
    old_cap = budget.approved(folder, "capacity")
    fields(old, evidence=digest(old_cap))
    fields(old_cap, expires_ns=p["expires_ns"], binding=p["binding"])
    fields(
        inventory,
        limit=old_cap["storage"]["controller"],
        signed=old_cap["standing"]["outside"]["controller"],
    )
    check_successor(old_cap, candidate, p)
    from . import graph, policy, standing

    hosts, proof = authority._extension(folder, permit, proof, prospective=p)
    policy.check_slots(hosts, proof, candidate["slots"])
    budget.evidence(
        {
            "scope": {"clock": proof["clock"]},
            "slots": candidate["slots"],
            "overheads": candidate["overheads"],
            "issued_ns": candidate["issued_ns"],
            "reserve_ns": candidate["overheads"]["close"]["observed_ns"],
        },
        permit["namespace"],
        enrolled=hosts,
    )
    standing.configuration(candidate, permit)
    standing.readers(candidate, hosts, proof)
    fields(p, plan=digest(graph.compile_plan()))
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("begin")
        fields(p["epoch"], phase=_partition(db, old_cap, candidate, trial))
        if p["epoch"]["phase"] == "expand":
            fields(p, expansion=trial["expansion"])
        expansion.reconcile(db, old_cap, candidate, parent, p)
        _live(db, database, permit, p, _keys(), now, parent)
    return approval(p)


def propose(permit, old, cap, volume, epoch, release, issued_ns, *, additions=None):
    """Produce unsigned operands. The previous enrollment and split are mandatory."""
    p = {
        **release,
        "purpose": "n03-operating-extension-v1",
        "paid": False,
        "activation": digest(permit),
        "predecessor": permit["code"],
        "run": permit["run"],
        "plan": permit["plan"],
        "namespace": "production",
        "controller": permit["google_controller"],
        "binding": old["binding"],
        "clock": old["clock"],
        "prior": epoch["placement"],
        "epoch": {k: v for k, v in epoch.items() if k != "placement"},
        "enrollment": old["enrollment"],
        "volume": volume,
        "previous_limit": old["storage"]["controller"]["limit"],
        "issued_ns": issued_ns,
        "expires_ns": old["expires_ns"],
        "limit": ceiling(volume),
    }
    if additions is not None:
        p["expansion"] = additions
    candidate = json.loads(encode(cap))
    if epoch["parent"] and epoch["phase"] in ("au", "expand"):
        p["limit"] = min(p["limit"], p["previous_limit"])
    candidate["storage"]["controller"]["limit"] = p["limit"]
    candidate.update(code=p["code"], issued_ns=issued_ns)
    candidate.pop("allocation", None)
    p["capacity"] = digest(candidate)
    candidate["allocation"] = digest(p)
    validate(permit, p)
    capacity(p, candidate)
    check_successor(old, candidate, p)
    return p, candidate


def _prior_code(proposal):
    e = proposal["epoch"]
    if not e["parent"]:
        return proposal["predecessor"]
    if (u := e.get("upgrade")) and e["generation"] == u["generation"]:
        return u["previous"]
    return proposal["code"]


def attempt_code(change, ordinal, original):
    """Select the immutable producer release from the signed attempt ordinal."""
    if not change or ordinal < change["epoch"]["release_row"]:
        return original
    for u in _intervals(change["epoch"]):
        if ordinal < u["row"]:
            return u["previous"]
    return change["code"]


def _writer_profile(old, candidate, proposal, expected):
    """Only a co-signed post-rotation executable may opt into shared staging."""
    capture = candidate["standing"]["capture"]
    if "serial_writer" not in capture or "serial_writer" in expected:
        # The full successor comparison still rejects removal or modification.
        return
    e = proposal["epoch"]
    require(
        capture["serial_writer"] == "n03-v1"
        and e["phase"] == "expand"
        and e["completed"] == 22
        and "earlier" in e.get("upgrade", {})
        and e["upgrade"]["generation"] == e["generation"]
        and proposal["code"] == candidate["code"] != old["code"]
        and not _split(old)
        and not _split(candidate)
        and candidate["pricing"] == "diagnosis"
        and not candidate["standing"].get("retain"),
        "unapproved writer profile",
    )
    expected["serial_writer"] = capture["serial_writer"]


def check_successor(old, candidate, proposal):
    """Existing assignments and numerical admission survive operational changes."""
    fields(
        old,
        code=_prior_code(proposal),
        binding=proposal["binding"],
        clock=proposal["clock"],
        enrollment=proposal["enrollment"],
    )
    require(candidate.keys() == old.keys() | {"allocation"}, "changed capacity scope")
    from . import numerics

    e = proposal["epoch"]
    require(
        e["parent"] == old.get("allocation")
        and proposal["previous_limit"] == old["storage"]["controller"]["limit"],
        "wrong capacity predecessor",
    )
    if "earlier" in e.get("upgrade", {}):
        require(not _split(old) and not _split(candidate), "AX rotation required")
    if e["phase"] == "growth":
        require(proposal["limit"] > proposal["previous_limit"], "no measured growth")
    elif e["parent"]:
        require(
            proposal["limit"] <= proposal["previous_limit"],
            "unapproved volume change at rotation",
        )
    retiring = e["phase"] == "au"
    expected = json.loads(encode(old["standing"]))
    _writer_profile(old, candidate, proposal, expected["capture"])
    for endpoint in expected["capture"].get("readers", []):
        if retiring and numerics.COMPATIBLE in endpoint.get("members", []):
            from . import graph

            endpoint["members"].remove(numerics.COMPATIBLE)
            profiles = {
                t["profile"]
                for t in graph.compile_plan().values()
                if t["member"] in endpoint["members"]
            }
            endpoint["profiles"] = [p for p in endpoint["profiles"] if p in profiles]
    added = set()
    if e["phase"] == "expand":
        added, _ = expansion.routes(old, candidate, proposal)
        expected["capture"]["readers"] = candidate["standing"]["capture"]["readers"]
    expected["outside"] = candidate["standing"]["outside"]
    require(
        candidate["standing"] == expected
        and expected["outside"].keys() == old["standing"]["outside"].keys() | added
        and candidate["storage"].keys() == old["storage"].keys() | added
        and candidate["storage"]["controller"]["initial"]
        == old["storage"]["controller"]["initial"]
        and candidate["storage"]["controller"]["protected"]
        == proposal["volume"]["protected"],
        "changed coverage or baseline",
    )
    for key in old.keys() - {
        "code",
        "storage",
        "issued_ns",
        "measurements",
        "allocation",
        "standing",
        "slots",
    }:
        fields(candidate, **{key: old[key]})
    special, sibling = _pair(old) if retiring else (None, None)
    slots = candidate["slots"]
    require(
        old["slots"].keys() <= slots.keys()
        and (e["phase"] == "expand" or slots.keys() == old["slots"].keys()),
        "changed roster",
    )
    retired = set(_keys())
    require(
        _split(old) == (e["phase"] in ("ax", "au"))
        or e["phase"] in ("growth", "expand"),
        "unexpected predecessor split",
    )
    if retiring:
        require(set(old["slots"][special]["allowed"]) == retired, "changed partition")
    require(
        len(retired) == 22
        and digest(sorted(retired)) == proposal["epoch"]["partition"],
        "different closed partition",
    )
    for name, prior in old["slots"].items():
        lane = slots[name]
        template = old["slots"][sibling] if name == special else prior
        for key in ("boot", "host_id", "cpu", "core", "root", "until_ns", "lease_ns"):
            require(prior[key] == lane[key], "changed worker placement")
        require(
            lane.keys() == template.keys()
            and lane["envelopes"].keys() == template["envelopes"].keys(),
            "changed placement schema",
        )
        skipped = {"cpu", "core", "root", "envelopes"}
        if name in (special, sibling):
            # A fresh paired measurement determines the simultaneous link
            # ceiling. Never round up or enlarge the previous reservation.
            skipped.update(("trial", "bandwidth"))
            require(
                lane["bandwidth"]
                == min(template["bandwidth"], lane["trial"]["bandwidth"] // 2)
                > 0,
                "unfunded paired bandwidth",
            )
        for key in template.keys() - skipped:
            require(
                template.get(key) == lane.get(key), "changed jobs or numerical profile"
            )
        if retiring or not _split(old):
            require(not retired.intersection(lane["allowed"]), "retired job eligible")
        for profile in template["envelopes"]:
            charge = lane["envelopes"][profile]
            original = template["envelopes"][profile]
            require(
                charge["trial"] == digest(lane["trial"])
                and charge["bandwidth"] == min(original["bandwidth"], lane["bandwidth"])
                and charge
                | {
                    "controller": original["controller"],
                    "trial": original["trial"],
                    "bandwidth": original["bandwidth"],
                }
                == original,
                "changed worker envelope",
            )
            r = original["controller"]
            require(
                charge["controller"] in (r, r | {"temporary": min(r.values())}),
                "unproven envelope change",
            )
    if retiring:
        require(slots[special]["trial"] == slots[sibling]["trial"], "unpaired trial")
    for boot, terms in old["storage"].items():
        if boot != "controller":
            require(candidate["storage"][boot] == terms, "changed worker ceiling")
    for k, v in old["standing"]["outside"].items():
        require(candidate["standing"]["outside"][k] >= v, "lost outside coverage")


def check_epoch(db, p):
    """Authenticate the stored prefix even after further trials of the same ID."""
    e = p["epoch"]
    record = db.execute(
        "select identity,first_row,prior,code from operating order by id desc limit 1"
    ).fetchone()
    require(
        record is not None
        and tuple(record) == (digest(p), e["first_row"], p["prior"], p["code"]),
        "different committed extension",
    )
    steps = _intervals(e)
    boundaries = {u["generation"]: u["row"] for u in steps}

    def release(generation):
        return next(
            (u["previous"] for u in steps if generation < u["generation"]), p["code"]
        )

    epochs = list(
        db.execute(
            "select id,identity,parent,first_row,code from operating order by id"
        )
    )
    require(
        len(epochs) == e["generation"]
        and epochs[0][3] == e["release_row"]
        and all(
            i == j + 1
            and parent == (epochs[j - 1][1] if j else None)
            and code == release(i)
            and first == boundaries.get(i, first)
            and (not j or first >= epochs[j - 1][3])
            for j, (i, _, parent, first, code) in enumerate(epochs)
        )
        and epochs[-1][2] == e["parent"],
        "broken operating chain",
    )
    require(
        tuple(db.execute("select code, namespace from control").fetchone())
        == (p["code"], "production"),
        "inconsistent release",
    )
    require(
        db.execute("select identity from continuation where id=1").fetchone()[0]
        == e["transition"],
        "different original continuation",
    )
    start = e["release_row"]
    for upgrade in steps:
        require(
            not db.execute(
                """select 1 from attempts where rowid>=? and rowid<? and
             json_extract(cast(grant as text),'$.code') is not ? limit 1""",
                (start, upgrade["row"], upgrade["previous"]),
            ).fetchone(),
            "wrong earlier release",
        )
        start = upgrade["row"]
    history = db.execute(
        "select * from attempts where rowid < ? order by rowid", (e["first_row"],)
    )
    require(legacy.row_seal(history) == e["attempts"], "changed earlier attempts")
    require(
        not db.execute(
            """select 1 from attempts where rowid>=? and
           (json_extract(cast(grant as text),'$.code') is not ? or (rowid>=? and started < ?)) limit 1""",
            (start, p["code"], e["first_row"], p["issued_ns"]),
        ).fetchone(),
        "mixed post-boundary attempt",
    )


def epoch(db, folder):
    installed = db.execute(
        "select 1 from sqlite_master where type='table' and name='operating'"
    ).fetchone()
    require(bool(installed) == present(folder), "partial operating release")
    if installed:
        require(
            db.execute(
                "select published from operating order by id desc limit 1"
            ).fetchone()[0]
            == 1,
            "incomplete operating publication",
        )
        p = read(folder, authority.activation(folder))
        check_epoch(db, p)
        return p


def _commit(db, p):
    e = p["epoch"]
    if e["parent"] is None:
        db.execute("""create table operating(id integer primary key,
                   identity text unique,first_row integer,prior text,code text,
                   published integer,parent text)""")
    else:
        row = db.execute(
            "select identity,published from operating order by id desc limit 1"
        ).fetchone()
        require(tuple(row) == (e["parent"], 1), "stale operating parent")
    db.execute(
        "insert into operating values(?,?,?,?,?,0,?)",
        (
            e["generation"],
            digest(p),
            e["first_row"],
            p["prior"],
            p["code"],
            e["parent"],
        ),
    )
    require(
        db.execute(
            "update control set code=? where code=? and mode='paused'",
            (p["code"], _prior_code(p)),
        ).rowcount
        == 1,
        "changed writer",
    )
    check_epoch(db, p)


def install(root, stage):
    """Commit release under the exclusive lock. Only signed, immutable staging is read.

    The ledger is the commit point. Replaying a lost reply finishes the same
    publication from its preserved stage. No worker start or resume occurs here.
    """
    from ..journal import atomic
    from . import continuation, physical, policy, successor, transport

    f = root / "fleet"
    database = f / "control.sqlite"
    a = authority.activation(f)
    require(
        stage.resolve() == stage
        and stage != f
        and not (f / "revoked").exists()
        and os.getuid() == a["dispatcher_uid"],
        "wrong release owner",
    )
    for name in authority.CHAIN + ("enrollment.json", "enrollment.sig"):
        require(
            (stage / name).read_bytes() == (f / name).read_bytes(), "changed anchors"
        )
    p = read(stage, a)
    fields(p, clock=authority.recorded(root))
    check_release(a, p)
    history = json.loads((f / continuation.FILE).read_bytes())
    original = successor._signed(f, *(bytes.fromhex(v) for v in history))
    continuation.validate(stage, original, live=False)
    authority.controller_ledger(a, database)
    proof = budget.approved(stage, "binding")
    cap = policy._capacity(stage, a, proof, time_ns())
    lanes = budget.approved(stage, "lanes")
    require(
        lanes == policy._lanes(a, proof, cap, folder=stage), "unqualified placement"
    )
    require("standing" in lanes, "not a diagnostic placement")
    journal = Journal(root, "production")
    sample = transport.receive(journal.base / "approval" / digest(cap), journal.secret)
    fields(
        sample,
        phase="approval",
        evidence=digest(cap),
        placement=digest(lanes),
        namespace="production",
        slower_ppm=cap["approval_slower_ppm"],
        pending=1,
        observed_ns=sample["end_ns"] - sample["start_ns"],
    )
    require(
        cap["issued_ns"] <= sample["start_ns"] < sample["end_ns"] <= time_ns(),
        "missing approval measurement",
    )
    old_trust = authority.placement_trust(f, p["prior"], standing=True)

    def prior(name, directory, pin):
        path = f / directory / pin
        value = authority.verify(
            old_trust,
            name,
            path.with_suffix(".json").read_bytes(),
            path.with_suffix(".sig").read_bytes(),
        )
        require(digest(value) == pin, "substituted predecessor")
        return value

    old = prior("lanes", "placements", p["prior"])
    parent = read(old_trust, a) if present(old_trust) else None
    require(
        p["epoch"]["parent"] == (digest(parent) if parent else None), "stale authority"
    )
    ancestor = prior("capacity", "measurements", old["evidence"])
    check_successor(ancestor, cap, p)

    # Read each immutable signed pair once for publication. Even if a staging
    # pathname changes across the commit, publish only these authenticated bytes.
    chain = {
        name: (f / name).read_bytes()
        for name in authority.CHAIN + ("enrollment.json", "enrollment.sig")
    }
    chain[FILE] = (stage / FILE).read_bytes()
    require(
        _verified(chain[FILE], chain["operator.pem"], chain["policy.pem"], encode(a))
        == p,
        "changed operating file",
    )
    pairs = {}
    for name, value in (("capacity", cap), ("lanes", lanes)):
        payload = (stage / (name + ".json")).read_bytes()
        signature = (stage / (name + ".sig")).read_bytes()
        require(
            authority.verify(stage, name, payload, signature) == value,
            "changed staged pair",
        )
        pairs[name + ".json"] = payload
        pairs[name + ".sig"] = signature
    with (
        (f / "controller.lock").open("a") as lock,
        closing(sqlite3.connect(database)) as db,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db.execute("begin immediate")
        state = db.execute("select mode,code from control").fetchone()
        require(state[0] == "paused", "cannot publish to active writer")
        installed = db.execute(
            "select 1 from sqlite_master where name='operating'"
        ).fetchone()
        last = (
            db.execute(
                "select identity from operating order by id desc limit 1"
            ).fetchone()[0]
            if installed
            else None
        )
        if last == p["epoch"]["parent"]:
            require(
                budget.approved(f, "lanes") == old
                and budget.approved(f, "capacity") == ancestor
                and epoch(db, f) == parent,
                "superseded placement",
            )
            evidence = SimpleNamespace(db=db, journal=journal)
            require(
                physical._read(evidence, "installation") is not None,
                "lost allocation origin",
            )
            expansion.reconcile(db, ancestor, cap, parent, p, journal=journal)
            _live(db, database, a, p, _keys(), time_ns(), parent)
            _commit(db, p)
            db.commit()
            db.execute("begin immediate")
        else:
            require(state[1] == p["code"], "foreign generation")
            check_epoch(db, p)
        require(
            not db.execute(
                "select 1 from attempts where rowid>=?", (p["epoch"]["first_row"],)
            ).fetchone(),
            "already in use",
        )
        if db.execute(
            "select published from operating order by id desc limit 1"
        ).fetchone()[0]:
            require(
                epoch(db, f) == p
                and budget.approved(f, "lanes") == lanes
                and budget.approved(f, "capacity") == cap,
                "changed active release",
            )
            return digest(lanes)
        # No rollback after the ledger commit. Partial file pairs cannot authorize work.
        if parent:
            require(read(f, a) in (parent, p), "unexpected certificate")
            atomic(f / FILE, chain[FILE])
        else:
            transport.put(f / FILE, chain[FILE])
        placement = digest(lanes)
        trust = f / "placements" / (placement + ".trust")
        for name, data in chain.items():
            transport.put(trust / name, data)
        for name, sub, pin in (
            ("capacity", "measurements", digest(cap)),
            ("lanes", "placements", placement),
        ):
            for ext in (".json", ".sig"):
                data = pairs[name + ext]
                transport.put(f / sub / (pin + ext), data)
                atomic(f / (name + ext), data)
            require(
                budget.approved(f, name) == (lanes if name == "lanes" else cap),
                "incomplete publication",
            )
        sync_directory(f)
        db.execute(
            "update operating set published=1 where id=?", (p["epoch"]["generation"],)
        )
        require(epoch(db, f) == p, "incomplete release")
        db.commit()
    return placement


def draft(root, previous, inventory, candidate, trial):
    """Produce prospective operands on the inactive writer, never an authorization."""
    from hashlib import sha256

    from . import graph

    folder = root / "fleet"
    permit = authority.activation(folder)
    database = folder / "control.sqlite"
    require(
        not (folder / "revoked").exists() and os.getuid() == permit["dispatcher_uid"],
        "wrong original owner",
    )
    old = budget.approved(folder, "capacity")
    lanes = budget.approved(folder, "lanes")
    parent = read(folder, permit) if present(folder) else None
    fields(
        lanes,
        evidence=digest(old),
        code=parent["code"] if parent else permit["code"],
        clock=authority.recorded(root),
    )
    previous_files = budget.sources()
    # Reconstruct the prior manifest from the old components. The original
    # permit must cover the entire reconstructed tree including unchanged files.
    for name in OPERATIONS | {_GATE}:
        path = previous / name
        if path.is_file():
            previous_files[name] = sha256(path.read_bytes()).hexdigest()
        else:
            previous_files.pop(name, None)
    release = compare_sources(permit, previous_files)
    fields(permit, plan=digest(graph.compile_plan()))
    keys = _keys()
    require(set(inventory["primary"].values()) == {str(root)}, "different ledger root")
    volume = measurement(
        inventory,
        candidate["storage"]["controller"]["protected"],
        candidate["standing"]["capture"]["reserve"],
    )
    with (
        (folder / "controller.lock").open("rb") as lock,
        closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db.execute("begin")
        phase = _partition(db, old, candidate, trial)
        cut = boundary(
            db,
            keys,
            lanes["code"],
            phase=phase,
            parent=parent,
            successor=release["code"],
        )
        p, cap = propose(
            permit,
            old,
            candidate,
            volume,
            cut | {"placement": digest(lanes)},
            release,
            time_ns(),
            additions=trial.get("expansion")
            if phase == "expand"
            else (parent or {}).get("expansion"),
        )
        expansion.reconcile(db, old, cap, parent, p)
        _live(db, database, permit, p, keys, time_ns(), parent)
        return p, cap


def main():
    """Run exactly one role-specific step. Signing the operator bytes is external."""
    import argparse

    from ..evidence import read as document
    from . import policy, transport

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("draft", "approve", "lanes", "install"))
    parser.add_argument("--private", type=Path, required=True)
    parser.add_argument("--stage", type=Path, required=True)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--database", type=Path)
    args = parser.parse_args()
    root, stage = args.private, args.stage
    os.umask(0o077)
    require(
        root.resolve(strict=True) == root
        and stage.resolve(strict=True) == stage
        and stage != root / "fleet"
        and not stage.stat().st_mode & 0o077,
        "private, separate staging required",
    )
    if args.step == "draft":
        require(args.previous is not None, "missing original source")
        proposal, cap = draft(
            root,
            args.previous,
            document(stage / "volume.json"),
            document(stage / "nomination.json"),
            document(stage / "ordinary.json"),
        )
        transport.put(stage / "proposal.json", encode(proposal))
        transport.put(stage / "capacity.json", encode(cap))
        print(digest(proposal))
    elif args.step == "approve":
        require(args.database is not None, "missing ledger")
        request = {
            "proposal": document(stage / "proposal.json"),
            "operator": (stage / "proposal.sig").read_bytes().hex(),
        }
        result = policy.approve_extension(
            root,
            args.database,
            request,
            document(stage / "volume.json"),
            document(stage / "capacity.json"),
            document(stage / "ordinary.json"),
        )
        transport.put(stage / FILE, encode(result))
        print(digest(result["proposal"]))
    elif args.step == "lanes":
        print(policy.authorize(root, "lanes", stage=stage))
    else:
        print(install(root, stage))


if __name__ == "__main__":
    main()
