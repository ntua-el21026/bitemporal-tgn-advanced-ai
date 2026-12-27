"""One controller disposition per generation, committed with the task transition.

The worker has its own journal and a lane link key. Only the controller can authenticate the
final SQLite row for the primary edition. A detached exercise has its own gate.
"""

import hmac
import json
import os
import sqlite3
import stat
from contextlib import closing
from hashlib import sha256

from ..design import require
from ..lineage import digest, fields
from ..readback import canonical


def assignment(grant):
    task = grant["task"]
    require(task["exclusive"], "not a recovery assignment")
    return {
        "key": task["key"],
        "generation": grant["generation"],
        "token": grant["token"],
        "lane": grant["lane"],
        "grant": digest(grant),
    }


def closure(store, key, number):
    """The closing bracket pins every receipt, which in turn pins its ticket."""
    path = f"attempts/{key}/{number}"
    begin = store.get(path + "/begin")
    end = store.get(path + "/end")
    fields(end, begin=digest(begin))
    return digest([key, number, end])


def _record(db, token):
    row = db.execute(
        """select token,id,generation,lane,grant,started,expires,
                       status,receipt,output,reason,ended from attempts where token=?""",
        (token,),
    ).fetchone()
    require(row is not None, "missing controller assignment")
    return {
        k: json.loads(v) if k in ("grant", "receipt", "output") and v is not None else v
        for k, v in dict(row).items()
    }


def _stamp(journal, record):
    return journal.sign(
        canonical(["recovery-publication-v1", journal.namespace, record])
    )


def seal(db, journal, token):
    """Must share the controller's open transaction. No sidecar commit window."""
    assert db.in_transaction
    record = _record(db, token)
    require(record["ended"] is not None, "unresolved publication")
    db.execute(
        "insert into recovery_publications values(?,?)",
        (token, _stamp(journal, record)),
    )


def _connect(store):
    path = store.root / "fleet/control.sqlite"
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("begin")
    return db


def _read(store, db, token):
    record = _record(db, token)
    proof = db.execute(
        "select signature from recovery_publications where token=?", (token,)
    ).fetchone()
    require(
        proof is not None
        and hmac.compare_digest(_stamp(store.journal, record), proof[0]),
        "unresolved or changed publication",
    )
    return record


def cut(store, *, registry=None):
    """Bind reported eligibility to a stable set of committed dispositions."""
    with closing(_connect(store)) as db:
        rows = []
        generations = {}
        for r in db.execute("""
            select t.id,t.state,t.generation,a.token,hex(p.signature)
              from tasks t left join attempts a on t.id=a.id
              left join recovery_publications p on p.token=a.token
              where t.id like 'R%' order by t.id,a.generation"""):
            record = _record(db, r["token"]) if r["token"] else None
            if registry is not None:
                key = r["id"]
                require(key in registry, "unregistered recovery assignment")
                previous = generations.get(key, 0)
                generation = record["generation"] if record else 0
                require(
                    generation == previous + int(record is not None),
                    "missing controller generation",
                )
                generations[key] = generation
            rows.append([list(r), record])
        if registry is not None:
            require(
                all(generations[r[0]] == r[2] for r, _ in rows)
                and (
                    store.namespace == "development"
                    or generations.keys() == registry.keys()
                ),
                "incomplete recovery assignment inventory",
            )
        return digest(rows)


def _inventory(state, path, *, optional=False):
    """Stream local identities. Keep only the names at each active directory level."""
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        if optional:
            return
        raise
    directory = stat.S_ISDIR(info.st_mode)
    require(directory or stat.S_ISREG(info.st_mode), "unexpected evidence type")
    # Include the directory itself, even if a writer stopped before its first file.
    state.update(os.fsencode(path))
    state.update(b"\0")
    state.update(
        f"{info.st_dev} {info.st_ino} {info.st_mode} {info.st_size} "
        f"{info.st_mtime_ns} {info.st_ctime_ns}\n".encode("ascii")
    )
    if directory:
        for name in sorted(os.listdir(path)):
            _inventory(state, os.path.join(path, name))


def report_cut(store):
    """Bind the signed ledger and all local recovery inputs to one private edition."""
    from .commands import batches

    state = sha256()
    for name in (
        "attempts",
        "references",
        "inputs",
        "qualifications",
        "releases",
        "assessment",
        "assessment-tables",
    ):
        _inventory(state, store.base / name, optional=True)
    for name in ("admissions/recovery", "fleet/decisions", "fleet/reviewer.pem"):
        _inventory(state, store.root / name, optional=True)
    if (store.root / "fleet/operator.pem").exists():
        from ..fleet.authority import chain

        for name in chain(store.root / "fleet"):
            _inventory(state, store.root / "fleet" / name)
    return digest([cut(store, registry=batches()), state.hexdigest()])


def accounting(rows):
    """Retain independently signed progress even if the worker tree is later lost."""
    fields = (
        "status",
        "started",
        "offered",
        "served",
        "served_exact",
        "verified",
        "verified_exact",
        "audit_attempted",
        "audit_served",
        "audit",
    )
    return {r["slot"]: {k: r[k] for k in fields} for r in rows}


def inventory(store, registry):
    """Reverse join from every committed controller map, before visiting directories."""
    if store.branch != "primary" or (
        store.namespace == "development"
        and not (store.root / "fleet/control.sqlite").is_file()
    ):
        return {}
    result = {}
    seen = set()
    with closing(_connect(store)) as db:
        require(
            not db.execute("""
            select 1 from recovery_publications p
            left join attempts a on a.token=p.token left join tasks t on t.id=a.id
            where t.id is null or a.ended is null limit 1""").fetchone(),
            "orphan recovery publication",
        )
        for key, token in db.execute("""
            select id,token from attempts where id like 'R%' and ended is not null
            order by id,generation"""):
            if key not in registry:
                continue
            record = _read(store, db, token)
            output = record["output"]
            if output is None:
                # A fenced assignment alone proves neither ticketing nor execution.
                require(
                    record["status"] not in ("accepted", "disturbed"),
                    "missing publication map",
                )
                continue
            grants = record["grant"]
            fields(
                grants,
                namespace=store.namespace,
                token=token,
                generation=record["generation"],
                lane=record["lane"],
            )
            slots = [slot.key for slot in registry[key]]
            fields(grants["task"], key=key, groups=slots, exclusive=True)
            attempts = output["attempts"]
            ids = set(attempts.values())
            eligible = set(output["eligible"])
            excluded = set(output["excluded"])
            blocks = result.setdefault(key, {})
            number = output.get("number", len(blocks))
            require(
                record["status"] in ("accepted", "disturbed")
                and type(number) is int
                and number == len(blocks) < min(3, record["generation"])
                and (not number or blocks[number - 1]["status"] == "disturbed")
                and set(slots) == set(attempts) == eligible | excluded
                and eligible.isdisjoint(excluded)
                and len(eligible) == len(output["eligible"])
                and (record["status"] != "disturbed" or not eligible)
                and len(ids) == len(slots)
                and all(ids)
                and seen.isdisjoint(ids)
                and (
                    "accounting" not in output
                    or set(output["accounting"]) == set(slots)
                ),
                "inconsistent signed recovery inventory",
            )
            blocks[number] = record
            seen.update(ids)
    return result


def _check(store, path, number, key, grant, receipt):
    begin = store.get(path + "/begin")
    end = store.get(path + "/end")
    fields(
        begin,
        assignment=assignment(grant),
        release=grant["release"],
        order=grant["task"]["groups"],
    )
    fields(begin["grant"], block=key, decision=grant["decision"])
    fields(begin["pre"], stratum=grant["stratum"])
    fields(grant, namespace=store.namespace)
    fields(grant["task"], key=key)
    require(
        grant["generation"] > number
        and (not number or grant["task"]["prior"] == begin["release"]),
        "assignment ancestry",
    )
    fields(
        receipt,
        grant=digest(grant),
        token=grant["token"],
        generation=grant["generation"],
        closure=closure(store, key, number),
        error=None,
        interruption=False,
    )
    require(
        begin["at"] <= end["at"] <= receipt["at"] <= grant["stop"],
        "late or premature publication",
    )


def _final(store, path, number, key, stamp, rows):
    with closing(_connect(store)) as db:
        record = _read(store, db, stamp["token"])
        grant = record["grant"]
        fields(
            record,
            id=key,
            lane=grant["lane"],
            generation=stamp["generation"],
            token=grant["token"],
        )
        require(assignment(grant) == stamp, "wrong generation")
        latest = db.execute(
            "select state,generation from tasks where id=?", (key,)
        ).fetchone()
        require(
            latest is not None and record["status"] in ("accepted", "disturbed"),
            "controller excluded publication",
        )
        receipt = record["receipt"]
        _check(store, path, number, key, grant, receipt)
        require(
            record["started"]
            <= store.get(path + "/begin")["at"]
            <= receipt["at"]
            <= min(record["ended"], record["expires"])
            and record["started"]
            <= receipt["written_ns"]
            <= record["expires"]
            == grant["stop"],
            "receipt outside reservation",
        )
        outcome = record["output"]
        require(
            outcome["attempts"] == {r["slot"]: r["attempt"] for r in rows}
            and outcome["block"] == rows[0]["block_id"]
            and outcome["reservation"] == rows[0]["reservation"],
            "substituted attempt",
        )
        if record["status"] == "disturbed":
            require(
                all(r["disturbed"] for r in rows) and not outcome["eligible"],
                "replacement not authorized",
            )
        else:
            require(
                tuple(latest) == ("accepted", record["generation"])
                and db.execute(
                    "select max(generation) from attempts where id=?", (key,)
                ).fetchone()[0]
                == record["generation"],
                "superseded generation",
            )
        for r in rows:
            if r["eligible"] and r["slot"] not in outcome["eligible"]:
                r.update(eligible=False, reason="unaccepted_policy")
            r.update(publication=record["status"], publication_id=digest(record))
        return record["status"] == "disturbed"


def resolve(store, path, number, key, rows, proposal):
    """Return whether this attempt can justify a subsequent whole-block replacement."""
    try:
        begin = store.get(path + "/begin")
        stamp = begin.get("assignment")
        if store.branch == "independent" or (
            store.namespace == "development" and stamp is None and proposal is None
        ):
            require(stamp is None and proposal is None, "foreign fleet scope")
            for r in rows:
                r["publication"] = (
                    "independent" if store.branch == "independent" else "standalone"
                )
            return True
        require(stamp is not None, "missing fleet binding")
        if proposal is not None:
            require(all(r["attempt"] for r in rows), "missing authenticated attempt")
            _check(store, path, number, key, *proposal)
            for r in rows:
                r["publication"] = "provisional"
            return True
        return _final(store, path, number, key, stamp, rows)
    except (
        ValueError,
        TypeError,
        KeyError,
        FileNotFoundError,
        IndexError,
        sqlite3.Error,
    ):
        for r in rows:
            r.update(
                publication="excluded_or_pending",
                eligible=False,
                reason=r["reason"] or "uncommitted_or_excluded",
            )
        return False
