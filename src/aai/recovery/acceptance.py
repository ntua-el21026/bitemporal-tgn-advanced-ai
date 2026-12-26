"""One controller disposition per generation, committed with the task transition.

The worker has its own journal and a lane link key. Only the controller can authenticate the
final SQLite row for the primary edition. A detached exercise has its own gate.
"""

import hmac
import json
import sqlite3
from contextlib import closing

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


def cut(store):
    """Bind reported eligibility to a stable set of committed dispositions."""
    with closing(_connect(store)) as db:
        rows = []
        for r in db.execute("""
            select t.id,t.state,t.generation,a.token,hex(p.signature)
              from tasks t left join attempts a on t.id=a.id
              left join recovery_publications p on p.token=a.token
              where t.id like 'R%' order by t.id,a.generation"""):
            rows.append([list(r), _record(db, r["token"]) if r["token"] else None])
        return digest(rows)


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
