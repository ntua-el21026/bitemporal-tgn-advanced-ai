"""Scoped approval for a controller transition and the isolated package harness.

Production uses the original full controller and its sole scheduler. The small
package writer below remains restricted to generated development inputs.
"""

import fcntl
import json
import os
import secrets
import sqlite3
import stat
import subprocess
import threading
import time
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile

from ..design import require
from ..evidence import unique
from ..journal import Journal, atomic, encode, private_dir
from ..lineage import digest, fields, pins
from . import authority, budget, graph, history, legacy, packages, successor, transport
from .capacity_v2 import peak


def _load(raw):
    return json.loads(raw, object_pairs_hook=unique)


def transfer(root, job, grant, source, target):
    from . import continuation

    return continuation.transfer(root, job, grant, source, target)


def _identity(folder, statement, signature):
    """Only an approved v2 transition may reach the isolated candidate service."""
    permit = authority.activation(folder)
    budget.verify_bytes((folder / "operator.pem").read_bytes(), statement, signature)
    doc = _load(statement)
    if permit["namespace"] == "production":
        from .continuation import validate

        require(
            os.getuid() == permit["policy_uid"] != permit["dispatcher_uid"],
            "policy approval requires the delegated service",
        )
        return validate(folder, doc, live=True)
    fields(permit, namespace="development")
    fields(
        doc,
        namespace="development",
        run=permit["run"],
        approved=True,
        paid=False,
        purpose="n03-transition-v2",
        code=budget.code(),
    )
    proof = budget.approved(folder, "binding")
    cap = budget.approved(folder, "capacity")
    prior = doc["prior"]
    fields(
        prior,
        activation=digest(permit),
        proof=digest(proof),
        namespace="development",
        code=permit["code"],
        clock=proof["clock"],
        plan=permit["plan"],
        capacity=digest(cap),
        records=digest(prior["comparison"]),
    )
    require(doc["code"] != permit["code"], "unchanged execution")
    fields(doc["bridge"], origin=digest(prior), recovery_producer=budget.producer())
    require(
        set(doc["bridge"]["records"]) == set(prior["comparison"]), "missing readback"
    )
    fields(doc["resources"], retained=prior["retained"])
    successor.placement(
        permit, proof, cap, doc["resources"], time.time_ns(), bridge=doc["bridge"]
    )
    return doc


def issue(home, statement, signature):
    """One restricted policy request under a dedicated key directory.

    Only the service reads its key. The operator controls the trust directory
    and signs the entire resource plan. No signing oracle for caller bytes.
    """
    base = private_dir(home)
    folder = base / "fleet"
    doc = _identity(folder, statement, signature)
    response = encode(
        {
            "purpose": "n03-placement-v2",
            "approved": True,
            "run": doc["run"],
            "namespace": doc["namespace"],
            "code": doc["code"],
            "transition": digest(doc),
            "placement": digest(doc["resources"]),
        }
    )
    path = base / "policy.key"
    st = path.lstat()
    require(
        stat.S_ISREG(st.st_mode)
        and not st.st_mode & 0o077
        and st.st_uid == os.getuid()
        and st.st_nlink == 1
        and not (base / "operator.key").exists(),
        "signer isolation",
    )
    with NamedTemporaryFile(dir=base) as msg:
        msg.write(response)
        msg.flush()
        result = subprocess.check_output(
            ["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", path, "-in", msg.name],
            timeout=10,
        )
    budget.verify_bytes((folder / "policy.pem").read_bytes(), response, result)
    return response, result


@contextmanager
def _lock(path, *, old=False):
    with path.open("rb" if old else "ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _package(grant):
    data = grant["package"]
    parts = tuple(
        packages.Batch(b["key"], b["generation"], tuple(map(tuple, b["positions"])))
        for b in data["batches"]
    )
    package = packages.Package(**(data | {"batches": parts}))
    return (
        package,
        packages.Limits(**grant["limits"]),
        packages.Binding(**grant["binding"]),
    )


def _put(path, secret, record):
    if path.exists():
        require(
            transport.receive(path, secret) == record, "conflicting durable mailbox"
        )
    else:
        transport.send(path, secret, record, new=True)


def _owner(folder, raw, grant, reader, name):
    """Revalidate code, approved placement, parent, generation and member."""
    doc = successor._signed(folder, *raw)
    fields(doc, namespace="development", code=budget.code())
    slot = doc["resources"]["slots"][name]
    fields(
        grant,
        lane=name,
        namespace="development",
        transition=digest(doc),
        boot=slot["boot"],
        cpu=slot["cpu"],
        runtime=slot["runtime"],
        lease_ns=slot["lease_ns"],
    )
    package, limits, binding = _package(grant)
    require(
        grant["token"] == digest({k: v for k, v in grant.items() if k != "token"})
        and limits.collect_ns <= doc["resources"]["until_ns"]
        and grant["stop"] == limits.stop()
        and reader.journal.namespace == "development"
        and grant["generation"] == digest([asdict(p) for p in package.batches])
        and binding.admission
        == reader.case.key
        == doc["resources"]["admissions"][package.member]
        and binding.version
        == reader.version
        == doc["bridge"]["versions"][package.member]
        and digest(reader.case.decision["runtime"]) == slot["runtime"]
        and package.parent in doc["prior"]["done"]
        and binding.parent == doc["prior"]["comparison"][package.parent]["seal"],
        "different package authority",
    )
    reader.read(reader.units[package.parent])
    require(
        reader.proofs[package.parent] == doc["bridge"]["records"][package.parent],
        "parent proof changed",
    )
    return package, limits, binding


def run(lane, name, folder, authorization, token, worker):
    """Start once, renew under the unchanged grant and bind every returned child."""
    pins(token)
    lane = private_dir(lane)
    job = transport.secure(lane / token, lane)
    require(
        worker.journal.base.parents[1] == job
        and worker.journal.previous.base.parents[1] == job / "legacy",
        "different worker storage",
    )
    secret = (lane / "link.key").read_bytes()
    with _lock(lane / "owner.lock"):
        grant = transport.receive(job / "grant", secret)
        fields(grant, token=token)
        require(
            transport.receive(lane / ("approval-" + grant["transition"]), secret)
            == [item.hex() for item in authorization],
            "changed placement record",
        )
        package, limits, binding = _owner(folder, authorization, grant, worker, name)
        if (job / "receipt").exists():
            return transport.receive(job / "receipt", secret)
        now = time.time_ns()
        require(
            grant["started"] <= now < min(grant["expires"], grant["transfer_until"])
            and not (job / "fenced").exists(),
            "stale delivery",
        )
        atomic(job / "started", encode([token, now]), new=True)
        worker.journal.seed(worker.case, create=True)
        beat = transport.pulse(job, secret, grant, now)
        stop = threading.Event()
        lost = threading.Event()

        def renew():
            current = beat
            while not stop.wait(grant["lease_ns"] / 3e9):
                try:
                    at = time.time_ns()
                    if (job / "fenced").exists() or at > min(
                        grant["stop"], current["at"] + grant["lease_ns"]
                    ):
                        lost.set()
                        return
                    current = transport.pulse(job, secret, grant, at, current)
                except (ValueError, OSError, TimeoutError):
                    lost.set()
                    return

        thread = threading.Thread(target=renew)
        thread.start()
        try:
            result = packages.execute(worker, package, limits, binding)
        finally:
            stop.set()
            thread.join()
        require(not lost.is_set() and not (job / "fenced").exists(), "lost renewal")
        receipt = {
            "token": token,
            "grant": digest(grant),
            "generation": grant["generation"],
            "at": time.time_ns(),
            "result": result,
        }
        transport.send(job / "receipt", secret, receipt, new=True)
        return transport.receive(job / "receipt", secret)


_SCHEMA = (
    history.SCHEMA
    + """
CREATE TABLE IF NOT EXISTS fence(owner PRIMARY KEY,identity,prior,created);
CREATE TABLE IF NOT EXISTS grants(token PRIMARY KEY,lane,grant,charge,started,expires,beat,
                                status,receipt,terminal);
CREATE UNIQUE INDEX IF NOT EXISTS one_active ON grants(lane) WHERE terminal IS NULL;
CREATE TABLE IF NOT EXISTS ownership(unit,position,task,generation,token,
                                    PRIMARY KEY(unit,position));
CREATE TABLE IF NOT EXISTS publication(unit,position,task,generation,token,pin,
                                      PRIMARY KEY(unit,position));
"""
)


@contextmanager
def controller(old, target, authorization, readers, links, *, source, timeout):
    """One successor writer. Reentry requires the same history and both signatures."""
    old = private_dir(old)
    target = private_dir(target)
    require(
        not old.is_relative_to(target) and not target.is_relative_to(old),
        "separate legacy and successor namespaces",
    )
    doc = successor._signed(old / "fleet", *authorization)
    fields(doc, namespace="development")
    require("bridge" in doc, "cross-version proof required")
    with _lock(target / "writer.lock"):
        layout = successor.authorize(
            old, *authorization, source=source, timeout=timeout, readers=readers
        )
        with (
            _lock(old / "fleet/controller.lock", old=True),
            closing(sqlite3.connect(target / "v2.sqlite")) as db,
        ):
            with closing(
                sqlite3.connect(
                    (old / "fleet/control.sqlite").as_uri() + "?mode=ro", uri=True
                )
            ) as prior:
                prior.execute("begin")
                fields(doc["prior"], tables=legacy._tables(prior))
            db.row_factory = sqlite3.Row
            db.executescript(_SCHEMA)
            with db:
                db.execute(
                    "insert or ignore into fence values(1,?,?,?)",
                    (digest(doc), digest(doc["prior"]), time.time_ns()),
                )
                fields(
                    db.execute("select * from fence where owner=1").fetchone(),
                    identity=digest(doc),
                    prior=digest(doc["prior"]),
                )
            yield Writer(db, old / "fleet", doc, layout, authorization, links)


class Writer:
    def __init__(self, db, folder, doc, layout, authorization, links):
        self.db = db
        self.folder = folder
        self.doc = doc
        self.layout = layout
        self.authorization = authorization
        self.tasks = graph.compile_plan(True)
        self.links = links
        self.identity = digest(doc)
        secret = Journal(folder.parent, "development").secret
        self.log = history.Decisions(db, secret, self.identity)
        self._audit()

    def _audit(self):
        # The operational index is reconstructible from the primary records.
        pending = set()
        owners = set()
        publications = set()
        for row in self.db.execute("select * from grants"):
            token = row["token"]
            grant = self._grant(row)
            package, _, _ = _package(grant)
            fields(
                grant,
                token=token,
                lane=row["lane"],
                started=row["started"],
                transition=self.identity,
            )
            owners.update(
                (package.unit, i, b.key, b.generation, token)
                for b in package.batches
                for i, _ in b.positions
            )
            require(
                (row["terminal"] is None) == (row["status"] in ("reserved", "issued")),
                "invalid terminal state",
            )
            if row["status"] == "accepted":
                require(row["receipt"] is not None, "missing accepted receipt")
                receipt = _load(self.log.read("receipt/" + token, row["receipt"]))
                fields(
                    receipt,
                    token=token,
                    grant=digest(grant),
                    generation=grant["generation"],
                )
                publications.update(
                    (package.unit, i, key, generation, token, pin)
                    for key, generation, i, pin in receipt["result"]["committed"]
                )
            pending.add("grant/" + token)
            if row["receipt"] is not None:
                self.log.read("receipt/" + token, row["receipt"])
                pending.add("receipt/" + token)
            if row["terminal"] is not None:
                label = "final/" + token
                pending.add(label)
                end = self.db.execute(
                    "select seal from history where label=?", (label,)
                ).fetchone()
                require(
                    end
                    and self.log.read(label, end[0])
                    == encode([row["status"], row["terminal"]]),
                    "unverified final disposition",
                )
        require(self.log.head()[0] == len(pending), "unindexed decision")
        for label, _ in self.log.restore(self.log.head()):
            pending.remove(label)
        require(not pending, "missing primary evidence")
        require(
            owners == set(map(tuple, self.db.execute("select * from ownership")))
            and publications
            == set(map(tuple, self.db.execute("select * from publication"))),
            "ownership or publication differs from authenticated decisions",
        )

    def _grant(self, row):
        record = _load(self.log.read("grant/" + row["token"], row["grant"]))
        require(encode(record["charge"]) == row["charge"], "changed reservation")
        return record["grant"]

    def _end(self, token, status, at):
        self.log.append("final/" + token, encode([status, at]))
        self.db.execute(
            "update grants set status=?,terminal=? where token=?", (status, at, token)
        )

    def accounting(self, *, measured=False):
        """Keep old reservation totals reconstructible. Use real cuts to issue."""
        if measured:
            from . import storage

            limits = self.doc["resources"]["storage"]
            target = Path(self.db.execute("pragma database_list").fetchone()[2]).parent
            scopes = {"controller": {"prior": self.folder.parent, "current": target}}
            for name, slot in self.layout["slots"].items():
                lane = private_dir(self.links[name][0])
                fields(slot, root=str(lane))
                scopes.setdefault(slot["boot"], {})[name] = lane
            require(set(scopes) == set(limits), "unmeasured handoff volume")
            volumes = {}
            for host, roots in scopes.items():
                sample = storage.inventory(roots)
                volumes[host] = {
                    "allocated": sample["allocated"],
                    "free": min(storage.available(p) for p in roots.values()),
                    "ambiguous": 0,
                }
            active = [
                _load(r[0])
                for r in self.db.execute(
                    "select charge from grants where terminal is null"
                )
            ]
            retained = {
                k: max(0, r["allocated"] - limits[k]["initial"])
                for k, r in volumes.items()
            }
            return retained, active, volumes
        retained = Counter(self.doc["prior"]["retained"])
        active = []
        for row in self.db.execute("select status,terminal,charge from grants"):
            cost = _load(row["charge"])
            if row["terminal"] is None:
                active.append(cost)
            else:
                for host, value in cost.items():
                    retained[host] += value["retained"]
                    if row["status"] != "accepted":
                        retained[host] += value["temporary"]
        return dict(retained), active

    def reserve(self, jobs, queries):
        """One atomic cohort. A crash before delivery still owns and charges it."""
        settings = self.doc["resources"]
        require(
            digest(self.doc) == self.identity
            and self.layout["slots"] == settings["slots"],
            "changed resource envelope",
        )
        grants = {}
        with self.db:
            self.db.execute("begin immediate")
            retained, active, volumes = self.accounting(measured=True)
            peak(
                self.layout,
                jobs,
                settings["storage"],
                retained,
                active,
                settings["recovery"],
                queries,
                tasks=self.tasks,
                volumes=volumes,
                reserve=os.statvfs(self.folder).f_frsize,
            )
            for name, (package, limits) in jobs.items():
                slot = self.layout["slots"][name]
                now = time.time_ns()
                stop = limits.stop()
                parent = self.doc["prior"]["comparison"][package.parent]
                require(
                    parent["complete"]
                    and package.parent in self.doc["prior"]["done"]
                    and now < stop < limits.collect_ns
                    and limits.collect_ns + limits.reserve_ns
                    <= self.layout["until_ns"],
                    "missing parent or inadequate time",
                )
                windows = [
                    settings["windows"][self.tasks[b.key]["profile"]]
                    for b in package.batches
                ]
                require(
                    all(
                        stop - now <= w["work_ns"]
                        and limits.collect_ns - stop <= w["collection_ns"]
                        for w in windows
                    ),
                    "time exceeds approval",
                )
                binding = packages.Binding(
                    self.doc["bridge"]["versions"][package.member],
                    settings["admissions"][package.member],
                    parent["seal"],
                )
                cost = packages.reservation(package, self.tasks, slot, limits, queries)
                grant = dict(
                    namespace="development",
                    transition=self.identity,
                    lane=name,
                    package=asdict(package),
                    limits=asdict(limits),
                    binding=asdict(binding),
                    generation=digest([asdict(b) for b in package.batches]),
                    stop=stop,
                    started=now,
                    expires=min(stop, now + slot["lease_ns"]),
                    nonce=secrets.token_hex(16),
                    transfer_until=now + min(w["transfer_ns"] for w in windows),
                    **{k: slot[k] for k in ("cpu", "runtime", "boot", "lease_ns")},
                )
                token = digest(grant)
                grant["token"] = token
                for part in package.batches:
                    task = self.tasks[part.key]
                    require(
                        part.key not in self.doc["prior"]["done"]
                        and graph.reason(task, slot, now) is None,
                        "unavailable assignment",
                    )
                    remaining = self.doc["prior"]["partial"].get(
                        part.key, task["groups"]
                    )
                    require(
                        part.generation
                        == self.doc["prior"]["generations"].get(part.key, 0) + 1,
                        "unexpected package generation",
                    )
                    for i, _ in part.positions:
                        require(i in remaining, "already served")
                        self.db.execute(
                            "insert into ownership values(?,?,?,?,?)",
                            (package.unit, i, part.key, part.generation, token),
                        )
                entry = self.log.append(
                    "grant/" + token, encode({"grant": grant, "charge": cost})
                )
                self.db.execute(
                    "insert into grants values(?,?,?,?,?,?,null,'reserved',null,null)",
                    (token, name, entry, encode(cost), now, grant["expires"]),
                )
                grants[name] = token
        return grants

    def _get(self, token):
        row = self.db.execute("select * from grants where token=?", (token,)).fetchone()
        require(
            row and self.identity == digest(self.doc), "missing or changed authority"
        )
        lane, key = self.links[row["lane"]]
        slot = self.layout["slots"][row["lane"]]
        fields(slot, root=str(lane))
        fields(slot["isolation"], credential=sha256(key).hexdigest())
        job = transport.secure(private_dir(lane) / token, lane)
        grant = self._grant(row)
        fields(grant, token=token, lane=row["lane"], transition=self.identity)
        return row, grant, job, key

    def deliver(self, token):
        row, grant, job, key = self._get(token)
        require(
            not row["terminal"]
            and row["status"] in ("reserved", "issued")
            and time.time_ns() < min(row["expires"], grant["transfer_until"]),
            "late delivery",
        )
        # No controller or predecessor signing key leaves its owner. Only
        # the authenticated ancestor closure is re-enveloped for this job.
        source = Journal(self.folder.parent, "development")
        replica = job / "legacy"
        replica.mkdir(mode=0o700, parents=True, exist_ok=True)
        private_dir(replica)
        target = Journal(replica, "development", create=True)
        from ..design import read_design
        from ..plan import plan

        units = plan(read_design())
        seen = set()

        def copy(name):
            if name in seen:
                return
            seen.add(name)
            item = self.doc["prior"]["comparison"][name]
            for parent in item["parents"]:
                copy(parent)
            unit = units[name]
            transport.relay(source, target, "immutable/" + item["admission"])
            transport.ledger(source, target, unit)
            for i, _, _ in item["groups"]:
                transport.relay(
                    source, target, source.path(unit, i).relative_to(source.base)
                )

        copy(grant["package"]["parent"])
        require(
            time.time_ns() < min(row["expires"], grant["transfer_until"]),
            "late transfer",
        )
        _put(
            job.parent / ("approval-" + self.identity),
            key,
            [item.hex() for item in self.authorization],
        )
        _put(job / "grant", key, grant)
        with self.db:
            self.db.execute("update grants set status='issued' where token=?", (token,))

    def capture(self, token):
        row, grant, job, key = self._get(token)
        require(not row["terminal"], "terminal grant")
        now = time.time_ns()
        beat, expires = transport.renewal(job, key, grant, row, now)
        entry = row["receipt"]
        receipt = (
            self.log.read("receipt/" + token, entry) if entry is not None else None
        )
        item = None
        if (job / "receipt").exists():
            item = transport.receive(job / "receipt", key, timestamp=True)
            fields(
                item, token=token, grant=digest(grant), generation=grant["generation"]
            )
            require(receipt is None or receipt == encode(item), "receipt changed")
            if (
                max(item["at"], item["written_ns"]) <= min(expires, now)
                and min(item["at"], item["written_ns"]) >= row["started"]
            ):
                receipt = encode(item)
        if now >= grant["limits"]["collect_ns"] or (receipt is None and now > expires):
            _put(job / "fenced", key, {"token": token})
            with self.db:
                self.db.execute("begin immediate")
                if item is not None and entry is None:
                    entry = self.log.append("receipt/" + token, encode(item))
                    self.db.execute(
                        "update grants set receipt=? where token=?", (entry, token)
                    )
                self._end(token, "unresolved", now)
            return False
        with self.db:
            if receipt is not None and entry is None:
                self.db.execute("begin immediate")
                entry = self.log.append("receipt/" + token, receipt)
            self.db.execute(
                "update grants set expires=?,beat=?,receipt=? where token=?",
                (expires, encode(beat) if beat else None, entry, token),
            )
        return receipt is not None

    def commit(self, token, reader):
        row, grant, job, key = self._get(token)
        if row["status"] == "accepted":
            return False
        require(self.capture(token), "no durable timely receipt")
        row, grant, job, key = self._get(token)
        package, limits, binding = _owner(
            self.folder, self.authorization, grant, reader, row["lane"]
        )
        source = Journal(job, "development")
        target = reader.journal.current
        require(source.secret != target.secret, "shared signing capability")
        unit = reader.units[package.unit]
        children = [i for b in package.batches for i, _ in b.positions]
        transport.ledger(source, target, unit, children)
        transport.relay(source, target, "immutable/" + reader.case.key)
        for group in children:
            path = source.path(unit, group)
            if path.exists():
                transport.relay(source, target, path.relative_to(source.base))
        receipt = _load(self.log.read("receipt/" + token, row["receipt"]))
        result = receipt["result"]
        verified, missing, rejected = packages.verify(
            reader, package, limits, binding, receipt=result
        )
        charged = sum(
            source.path(unit, g).stat().st_blocks * 512 + 16384
            for g in children
            if source.path(unit, g).exists()
        )
        require(
            result["reason"] is None
            and result["charged"] == charged <= limits.retained
            and result["queries"]
            == sum(n for b in package.batches for _, n in b.positions)
            <= limits.queries
            and 0 < result["peak_kib"] * 1024 <= limits.memory,
            "unverified package totals",
        )
        expected = [
            [b.key, b.generation, i, verified[b.key, b.generation, i]]
            for b in package.batches
            for i, _ in b.positions
            if (b.key, b.generation, i) in verified
        ]
        require(
            not missing and not rejected and receipt["result"]["committed"] == expected,
            f"incomplete or conflicting return: {missing}, {rejected}",
        )
        with self.db:
            self.db.execute("begin immediate")
            live = self.db.execute(
                "select * from grants where token=?", (token,)
            ).fetchone()
            require(
                dict(live) == dict(row)
                and not (job / "fenced").exists()
                and transport.receive(job / "receipt", key, timestamp=True) == receipt,
                "changed generation or receipt",
            )
            for task, generation, group, pin in expected:
                ownership = self.db.execute(
                    "select * from ownership where unit=? and position=?",
                    (package.unit, group),
                ).fetchone()
                fields(ownership, task=task, generation=generation, token=token)
                self.db.execute(
                    "insert into publication values(?,?,?,?,?,?)",
                    (package.unit, group, task, generation, token, pin),
                )
            at = time.time_ns()
            require(at < limits.collect_ns, "collection deadline")
            self._end(token, "accepted", at)
        return True


def main():
    """One bounded local service call. Accept a transition and signature only."""
    import sys

    (home,) = sys.argv[1:]
    request = _load(sys.stdin.buffer.readline(16 << 20))
    require(set(request) == {"statement", "signature"}, "invalid placement request")
    data, sig = issue(
        Path(home),
        bytes.fromhex(request["statement"]),
        bytes.fromhex(request["signature"]),
    )
    print(json.dumps({"approval": data.hex(), "decision": sig.hex()}))


if __name__ == "__main__":
    main()
