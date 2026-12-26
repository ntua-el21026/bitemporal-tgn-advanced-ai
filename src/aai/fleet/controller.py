"""One local SQLite transition authority, with generation-specific POSIX mailboxes.

Adapts the author's v1.3 scheduler, capacity, dispatch journal and accounting rules
to the course DAG. Agent processes never connect to the controller database.
"""

import json
import secrets
import sqlite3
from pathlib import Path
from time import monotonic_ns, time_ns

from .. import admission, campaign
from ..design import read_design, require
from ..evidence import read
from ..journal import Journal, atomic, encode, private_dir
from ..lineage import digest, fields
from ..plan import plan
from ..recovery import acceptance, gates
from ..recovery.store import Store
from . import budget, graph, transport

SCHEMA = """
CREATE TABLE control(mode,namespace,code,assessment,start);
CREATE TABLE approvals(sequence INTEGER PRIMARY KEY,identity UNIQUE,manifest);
CREATE TABLE tasks(id PRIMARY KEY,state,generation,ready,remaining,release);
CREATE TABLE attempts(token PRIMARY KEY,id,generation,lane,grant,started,expires,
    status,beat,receipt,output,reason,ended, UNIQUE(id,generation));
CREATE UNIQUE INDEX one_live ON attempts(lane) WHERE ended IS NULL;
CREATE TABLE recovery_publications(token PRIMARY KEY,signature BLOB NOT NULL);
CREATE TABLE events(seq INTEGER PRIMARY KEY,at,event,detail);
"""


def status(root):
    path = root / "fleet/control.sqlite"
    if not path.is_file():
        return {
            "clock": "present"
            if (root / "n03/production/clock").exists()
            else "unstarted",
            "controller": "absent",
        }
    from contextlib import closing

    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        mode, ns, version, assessment, _start = db.execute(
            "select * from control"
        ).fetchone()
        return {
            "namespace": ns,
            "mode": mode,
            "code": version,
            "assessment": assessment,
            "tasks": dict(
                db.execute("select state,count(*) from tasks group by state")
            ),
            "attempts": dict(
                db.execute("select status,count(*) from attempts group by status")
            ),
            "live": db.execute(
                "select id,generation,lane,expires from attempts where ended is null"
            ).fetchall(),
            "charged_ns": db.execute(
                "select coalesce(sum(ended-started),0) from attempts"
            ).fetchone()[0],
            "withheld": db.execute(
                "select id,reason from attempts where status='failed'"
            ).fetchall(),
            "latest": db.execute(
                "select at,event,detail from events order by seq desc limit 1"
            ).fetchone(),
        }


def control(root, action):
    path = root / "fleet/control.sqlite"
    require(path.is_file(), "no controller")
    db = sqlite3.connect(path)
    try:
        with db:
            db.execute("begin immediate")
            mode = db.execute("select mode from control").fetchone()[0]
            if action == "pause":
                require(mode != "closed", "closed campaign")
                action = "drain"
            elif action == "resume":
                require(mode == "paused", "owners must drain first")
                action = "running"
            elif action == "close":
                require(mode == "paused", "drain first")
                if (
                    db.execute("select namespace from control").fetchone()[0]
                    == "production"
                ):
                    atomic(root / "n03/production/closed", encode({"at": time_ns()}))
                action = "closed"
            else:
                raise ValueError("control verb")
            db.execute("update control set mode=?", (action,))
            db.execute(
                "insert into events(at,event,detail) values(?,?,?)",
                (time_ns(), action, "{}"),
            )
    finally:
        db.close()


class Controller:
    def __init__(self, root, development=False, *, create=False):
        self.root = private_dir(root)
        self.folder = self.root / "fleet"
        self.dev = development
        self.ns = "development" if development else "production"
        self.graph = graph.compile_plan(development)
        self.version = budget.code()
        self.study = read_design()
        self.units = plan(self.study)
        self.reader = None
        self.config = {}
        self.journal = Journal(root, self.ns)
        path = self.folder / "control.sqlite"
        require(path.is_file() != create, "controller initialization")
        self.db = sqlite3.connect(path, timeout=30)
        self.db.row_factory = sqlite3.Row
        if create:
            self.db.executescript(SCHEMA)
            with self.db:
                now = time_ns()
                self.db.execute(
                    "insert into control values(?,?,?,?,?)",
                    ("running", self.ns, self.version, None, now),
                )
                self.db.executemany(
                    "insert into tasks values(?,?,?,?,?,null)",
                    (
                        (
                            k,
                            "waiting" if t["parents"] else "ready",
                            0,
                            now,
                            encode(t["groups"]),
                        )
                        for k, t in self.graph.items()
                    ),
                )
        c = self.row()
        require(
            c["namespace"] == self.ns and c["code"] == self.version,
            "controller version or namespace changed",
        )
        self.configure()

    def row(self):
        return self.db.execute("select * from control").fetchone()

    def log(self, event, **detail):
        self.db.execute(
            "insert into events(at,event,detail) values(?,?,?)",
            (time_ns(), event, json.dumps(detail)),
        )

    def configure(self):
        stamp = tuple(
            (p.stat().st_ino, p.stat().st_mtime_ns)
            for p in [self.folder / "lanes.json"]
            + (
                []
                if self.dev
                else [self.folder / "lanes.sig", self.folder / "reviewer.pem"]
            )
        )
        if stamp == getattr(self, "stamp", None):
            return
        config = (
            read(self.folder / "lanes.json")
            if self.dev
            else budget.approved(self.folder, "lanes")
        )
        fields(config, namespace=self.ns, code=self.version)
        if config == self.config:
            self.stamp = stamp
            return
        slots = config["slots"]
        graph.capacity(slots)
        paths = [private_dir(Path(s["root"])) for s in slots.values()]
        require(
            len(set(paths)) == len(paths)
            and all(
                not p.is_relative_to(self.root) and not self.root.is_relative_to(p)
                for p in paths
            ),
            "distinct private lane roots",
        )
        for name, s in slots.items():
            require(
                name.isidentifier()
                and s["provider"] == ("development" if self.dev else "google")
                and s["lease_ns"] > 0
                and s["protected"]
                and s["until_ns"] > 0,
                "invalid lane",
            )
            if name in self.config.get("slots", {}):
                require(
                    s["root"] == self.slots[name]["root"], "new root requires new lane"
                )
        require(
            all(
                name in slots
                for (name,) in self.db.execute(
                    "select lane from attempts where ended is null"
                )
            ),
            "retain draining lane until reconciliation",
        )
        self.stamp = stamp
        self.config, self.slots = config, slots

    def link(self, name):
        return (self.folder / "keys" / name).read_bytes()

    def cut(self):
        done = {
            r["id"]: digest(json.loads(r["output"]))
            for r in self.db.execute(
                "select id,output from attempts where status='accepted'"
            )
        }
        return {
            "done": done,
            "running": dict(
                self.db.execute("select id,lane from attempts where ended is null")
            ),
            "assessment": self.row()["assessment"],
            "strata": {
                k: json.loads(v)["stratum"]
                for k, v in self.db.execute(
                    "select id,grant from attempts where status='accepted' and id like 'R%'"
                )
            },
            "replacements": dict(
                self.db.execute(
                    "select id,release from tasks where state='ready' and release is not null"
                )
            ),
            "failed": sorted(
                k
                for (k,) in self.db.execute("select id from tasks where state='failed'")
            ),
            "attempt_costs": digest(
                [
                    [
                        r["token"],
                        r["started"],
                        r["ended"],
                        r["status"],
                        r["reason"],
                        digest(json.loads(r["receipt"] or "null")),
                        digest(json.loads(r["output"] or "null")),
                    ]
                    for r in self.db.execute(
                        "select token,started,ended,status,reason,receipt,output from attempts where ended is not null order by token"
                    )
                ]
            ),
            "observations": self.db.execute(
                "select count(*) from attempts where ended is not null"
            ).fetchone()[0],
            "capacity": digest(self.config),
            "partial": {
                k: json.loads(v)
                for k, v in self.db.execute(
                    "select id,remaining from tasks where generation>0 and state!='accepted'"
                )
            },
        }

    def assess(self):
        if not self.dev:
            campaign.require_clock(self.root)
        require(
            not self.row()["assessment"]
            and all(
                self.graph[k]["exclusive"]
                for (k,) in self.db.execute(
                    "select id from tasks where state!='accepted'"
                )
            ),
            "unfinished diagnosis",
        )
        if self.dev:
            from ..publication import reduce_store

            key = next(iter(self.graph))
            result = reduce_store(
                self.study, self.units, self.root, True, self.root / "tables/n03", key
            )
            require(
                result["verified"] == 3 and result["withheld"] == 0,
                "generated controls and original",
            )
            identity = digest(["development-only", result, self.cut()])
        else:
            store = Store(self.root, self.ns)
            identity = (
                digest(store.get("assessment"))
                if store.has("assessment")
                else gates.assess(store)
            )
        with self.db:
            self.db.execute("update control set assessment=?", (identity,))
            self.log("assessment", identity=identity)

    def advance(self):
        done = {
            k for (k,) in self.db.execute("select id from tasks where state='accepted'")
        }
        if self.row()["assessment"]:
            done.add("assessment")
        with self.db:
            unlocked = [
                (time_ns(), k)
                for (k,) in self.db.execute(
                    "select id from tasks where state='waiting'"
                )
                if set(self.graph[k]["parents"]) <= done
            ]
            self.db.executemany(
                "update tasks set state='ready',ready=? where id=?", unlocked
            )

    def _reader(self, t):
        from ..sealed import open_case
        from ..worker import Worker

        unit = self.units[t["unit"]]
        if self.reader is None or self.reader[0] != unit.member:
            self.reader = None
            if self.dev:
                w = campaign.worker(self.study, self.root, unit, True)
            else:
                case = open_case(
                    self.root, (unit.dataset, unit.model, unit.training_seed)
                )
                w = Worker(self.study, case, self.journal, readonly=True)
            self.reader = unit.member, w
        return self.reader[1]

    def admit(self, at):
        if self.dev:
            return None
        clock = campaign.require_clock(self.root)
        current = budget.approved(self.folder, "current")
        require(budget.natural(current["sequence"]), "authority sequence")
        previous = self.db.execute(
            "select sequence,identity from approvals order by sequence desc limit 1"
        ).fetchone()
        pin = digest(current)
        if previous is None or previous["sequence"] < current["sequence"]:
            with self.db:
                self.db.execute(
                    "insert into approvals values(?,?,?)",
                    (current["sequence"], pin, encode(current)),
                )
        else:
            require(previous["identity"] == pin, "conflicting or older approval")
        self.authorization = pin
        key = "diagnosis" if not self.row()["assessment"] else "recovery"
        require(
            current["cut_id"] == digest(self.cut()),
            "progress changed, reprice before dispatch",
        )
        if key == "diagnosis":
            scope = {
                "clock": clock,
                "namespace": self.ns,
                "stage": key,
                "version": self.version,
                "stratum": key,
            }
            return budget.verify(
                self.root, scope, current["decisions"][key], at, live=True
            )
        return current

    def schedule(self):
        changed = (
            self.db.execute(
                "select count(*) from attempts where ended is not null"
            ).fetchone()[0],
            self.row()["assessment"],
        )
        if getattr(self, "changed", None) != changed:
            self.advance()
            self.changed = changed
        if self.row()["mode"] != "running":
            return []
        at = time_ns()
        active = {
            r["lane"]: json.loads(r["grant"])
            for r in self.db.execute(
                "select lane,grant from attempts where ended is null"
            )
        }
        measured = {}
        for key, payload in self.db.execute(
            "select id,grant from attempts where status='accepted' and id like 'R%'"
        ):
            if self.graph[key]["family"] == "minimal":
                measured.setdefault(key[:3], set()).add(json.loads(payload)["stratum"])
        ready = []
        for r in self.db.execute(
            "select * from tasks where state='ready' order by ready,id"
        ):
            t = self.graph[r["id"]]
            groups = json.loads(r["remaining"])
            if t["family"] == "isolated":
                t = t | {"groups": groups}
            if t["family"] == "profile":
                t = t | {"strata": sorted(measured.get(t["key"][:3], set()))}
            if t["exclusive"] and t["audits"]:
                schedule = t["key"][:3]
                if not (
                    self.root / "n04" / self.ns / "primary/references" / schedule
                ).exists():
                    if any(g["task"]["key"][:3] == schedule for g in active.values()):
                        continue
                    t = t | {"reference": schedule}
            ready.append(t | {"since": r["ready"], "prior": r["release"]})
        if not ready:
            return []
        busy = {g["boot"] for g in active.values()}
        locked = {g["boot"] for g in active.values() if g["task"]["exclusive"]}
        free = {
            k: s
            for k, s in self.slots.items()
            if k not in active and s["boot"] not in locked and self.present(k, at)
        }
        if not free:
            reason = {
                name: "busy"
                if name in active
                else "exclusive reservation"
                if s["boot"] in locked
                else "unavailable or stale registration"
                for name, s in self.slots.items()
            }
            if getattr(self, "idle", None) != reason:
                with self.db:
                    self.log("wait", reasons=reason, ready=len(ready))
                self.idle = reason
            return []
        for lane, slot in free.items():
            last = self.db.execute(
                "select grant from attempts where lane=? and status='accepted' order by ended desc limit 1",
                (lane,),
            ).fetchone()
            if last:
                free[lane] = slot | {"resident": json.loads(last[0])["task"]["member"]}
        budget_doc = self.admit(at)
        if not self.dev:
            # Price once for all simultaneous grants in this cut. Filter
            # approved scopes before matching to avoid stranding a finite grant.
            for name in list(free):
                slot = free[name]
                proof = budget_doc
                if self.row()["assessment"]:
                    decision = budget_doc["decisions"].get(slot.get("stratum"))
                    if not decision:
                        del free[name]
                        continue
                    from ..lineage import pins

                    pins(decision)
                    authority = read(self.folder / "decisions" / (decision + ".json"))
                    proof = budget.verify(
                        self.root, authority["scope"], decision, at, live=True
                    )
                    require(
                        proof["scope"]["stratum"] == slot["stratum"]
                        and proof["scope"]["host"] == slot["boot"]
                        and proof["scope"]["runtime"] == slot["runtime"]
                        and proof["cut"]["assessment"] == self.row()["assessment"],
                        "assessment changed",
                    )
                if "bounded" in proof:
                    free[name] = slot | {"allowed": proof["bounded"]["keys"]}
            ready = [
                t
                for t in ready
                if t["exclusive"]
                or admission.decision_path(
                    self.root,
                    tuple(
                        t["member"].split("/")[:2] + [int(t["member"].split("/")[2])]
                    ),
                ).exists()
            ]
        self.ready = {t["key"]: t for t in ready}
        grants, idle = graph.place(ready, free, busy, at)
        with self.db:
            if idle or not grants:
                reason = idle or {"all": "busy, absent or reserved"}
                if getattr(self, "idle", None) != reason:
                    self.log("wait", reasons=reason, ready=len(ready))
                    self.idle = reason
        issued = []
        schedules = set()
        for lane, key in grants.items():
            t = self.ready[key]
            if t.get("reference"):
                require(key[:3] not in schedules, "duplicate reference writer")
                schedules.add(key[:3])
            try:
                issued.append(self.claim(lane, t, budget_doc))
            except (OSError, ValueError, KeyError) as exc:
                with self.db:
                    self.log("blocked", key=key, lane=lane, reason=str(exc))
        return issued

    def present(self, name, at):
        slot = self.slots[name]
        file = Path(slot["root"]) / "online"
        try:
            if not file.exists() or (file.parent / "stop").exists():
                return False
            record = transport.receive(file, self.link(name))
            return (
                record["boot"] == slot["boot"]
                and record["code"] == self.version
                and record["runtime"] == slot["runtime"]
                and 0 <= time_ns() - record["at"] < slot["lease_ns"]
            )
        except (OSError, ValueError, TypeError, KeyError):
            return False

    def claim(self, lane, t, doc):
        slot = self.slots[lane]
        token = secrets.token_hex(16)
        deadline = slot["until_ns"]
        grant = {
            "token": token,
            "task": t,
            "lane": lane,
            "namespace": self.ns,
            "boot": slot["boot"],
            "cpu": slot["cpu"],
            "runtime": slot["runtime"],
            "code": self.version,
            "lease_ns": slot["lease_ns"],
            "decision": None,
        }
        if t["exclusive"]:
            seal = slot["releases"][t["member"]]
            require(t["prior"] in (None, seal), "changed replacement conditions")
            grant.update(stratum=slot["stratum"], release=seal)
            if not self.dev:
                decision = doc["decisions"][slot["stratum"]]
                store = Store(self.root, self.ns)
                scope = store.get("releases/" + seal)["scope"]
                doc = budget.verify(self.root, scope, decision, time_ns(), live=True)
                grant["decision"] = decision
        else:
            w = self._reader(t)
            grant["admission"] = w.case.key
            grant["chunk"] = slot.get("chunk")
            require(
                grant["chunk"] is None
                or type(grant["chunk"]) is int
                and grant["chunk"] > 0,
                "invalid chunk width",
            )
            require(
                digest(self._runtime(t)) == slot["runtime"],
                "unqualified member runtime",
            )
        if not self.dev:
            require(doc["slots"] == self.slots, "changed capacity")
            budget.fresh(doc, time_ns(), doc["cut_id"])
            grant.update(
                decision=digest(doc),
                cut_id=doc["cut_id"],
                authorization=self.authorization,
                decision_until=doc["expires_ns"],
            )
            if "bounded" in doc:
                require(t["key"] in doc["bounded"]["keys"], "outside qualification set")
                deadline = min(deadline, doc["bounded"]["stop_ns"])
            deadline = min(
                deadline, doc["scope"]["clock"]["deadline_ns"], budget.COURSE_END
            )
        grant["stop"] = deadline - (10**9 if self.dev else doc["reserve_ns"])
        require(time_ns() < grant["stop"], "close reserve")
        with self.db:
            self.db.execute("begin immediate")
            require(self.row()["mode"] == "running", "paused")
            k = t["key"]
            gen = self.db.execute(
                "update tasks set state='active',generation=generation+1 where id=? and state='ready' returning generation",
                (k,),
            ).fetchone()
            require(gen, "stale readiness")
            grant["generation"] = gen[0]
            now = time_ns()
            self.db.execute(
                "insert into attempts(token,id,generation,lane,grant,started,expires,status) values(?,?,?,?,?,?,?,?)",
                (
                    token,
                    k,
                    gen[0],
                    lane,
                    encode(grant),
                    now,
                    min(grant["stop"], now + slot["lease_ns"]),
                    "transfer",
                ),
            )
            self.log(
                "reserved",
                lane=lane,
                key=k,
                generation=gen[0],
                wait_ns=now - t["since"],
            )
        try:
            self.dispatch(grant)
        except OSError:
            # Publication may be durable even if directory fsync failed.
            # The next reconciliation checks the exact mailbox token.
            raise
        except ValueError as exc:
            self.finish(
                self.db.execute(
                    "select * from attempts where token=?", (token,)
                ).fetchone(),
                "interrupted",
                detail=str(exc),
            )
            raise
        return token

    def _runtime(self, t):
        if self.dev:
            return self._reader(t).case.decision["runtime"]
        u = self.units[t["unit"]]
        return read(
            admission.decision_path(self.root, (u.dataset, u.model, u.training_seed))
        )["runtime"]

    def dispatch(self, g):
        base = Path(self.slots[g["lane"]]["root"])
        job = transport.secure(base / "jobs" / g["token"], base)
        job.mkdir(parents=True, mode=0o700, exist_ok=True)
        start = monotonic_ns()
        size = transport.transfer(self.root, job, g, self.ns)
        with self.db:
            self.db.execute("begin immediate")
            require(
                self.row()["mode"] == "running" and time_ns() < g["stop"], "draining"
            )
            self.db.execute(
                "update attempts set status='issued',expires=? where token=?",
                (
                    g["stop"]
                    if g["task"]["exclusive"]
                    else min(g["stop"], time_ns() + g["lease_ns"]),
                    g["token"],
                ),
            )
            self.log(
                "transfer",
                token=g["token"],
                bytes=size,
                elapsed_ns=monotonic_ns() - start,
            )
            if not self.dev:
                campaign.require_clock(self.root)
                current = budget.approved(self.folder, "current")
                require(
                    digest(current) == g["authorization"]
                    and current["cut_id"] == g["cut_id"]
                    and current["decisions"].get(g.get("stratum", "diagnosis"))
                    == g["decision"]
                    and time_ns() < g["decision_until"],
                    "stale authorization during transfer",
                )
            transport.send(base / "grant", self.link(g["lane"]), g)

    def finish(
        self, row, state, *, detail=None, output=None, remaining=None, release=None
    ):
        with self.db:
            self.db.execute("begin immediate")
            token = row["token"]
            require(
                self.db.execute(
                    "update attempts set ended=?,status=?,output=?,reason=? where token=? and ended is null",
                    (time_ns(), state, encode(output), detail, token),
                ).rowcount
                == 1,
                "lost generation",
            )
            disposition = (
                "ready"
                if state in ("expired", "interrupted", "disturbed", "continued")
                else state
            )
            require(
                self.db.execute(
                    "update tasks set state=?,remaining=coalesce(?,remaining),release=coalesce(?,release) where id=? and generation=?",
                    (
                        disposition,
                        encode(remaining) if remaining is not None else None,
                        release,
                        row["id"],
                        row["generation"],
                    ),
                ).rowcount
                == 1,
                "fenced",
            )
            if self.graph[row["id"]]["exclusive"]:
                acceptance.seal(self.db, self.journal, token)
            self.log(state, token=token, reason=detail)

    def publish(self, row, job):
        # A duplicate notification may refer to a previously completed generation.
        current = self.db.execute(
            "select * from attempts where token=?", (row["token"],)
        ).fetchone()
        require(current is not None, "unknown publication")
        if current["ended"] is not None:
            return
        require(
            current["status"] == "publishing"
            and current["receipt"] == row["receipt"]
            and current["grant"] == row["grant"],
            "stale publication",
        )
        g = json.loads(row["grant"])
        t = g["task"]
        receipt = json.loads(row["receipt"])
        start = monotonic_ns()
        try:
            if t["exclusive"]:
                size, output, retry = transport.recovery(
                    self.root, job, g, self.ns, receipt
                )
                state = "disturbed" if retry else "accepted"
                left = None
                detail = json.dumps(output["excluded"]) if output["excluded"] else None
            else:
                size, output, failed = transport.diagnostic(
                    self.root, job, g, self.ns, self._reader(t)
                )
                left = [i for i in t["groups"] if i not in output and i not in failed]
                detail = json.dumps(failed) if failed else None
                if failed:
                    # Other siblings can still finish. The failed child remains
                    # in the authenticated attempt history and blocks assessment.
                    state = "continued" if left else "failed"
                elif left:
                    state = "interrupted" if receipt["error"] else "continued"
                else:
                    state = "accepted"
            if (
                receipt["error"]
                and not receipt["interruption"]
                and not (not t["exclusive"] and failed)
            ):
                state = "failed"
                detail = receipt["error"]
            if (
                t["family"] == "isolated"
                and state == "accepted"
                and self.db.execute(
                    "select 1 from attempts where id=? and reason is not null and status='continued'",
                    (row["id"],),
                ).fetchone()
            ):
                state = "failed"
                detail = "earlier child failure"
            with self.db:
                self.log(
                    "readback",
                    token=g["token"],
                    bytes=size,
                    elapsed_ns=monotonic_ns() - start,
                )
            self.finish(
                row,
                state,
                output=output,
                detail=detail,
                remaining=left,
                release=g.get("release"),
            )
        except (
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            RuntimeError,
            OSError,
        ) as exc:
            if (
                t["exclusive"]
                and isinstance(exc, OSError)
                and not isinstance(exc, FileNotFoundError)
            ):
                # The durable receipt and generation stay in "publishing".
                raise
            self.finish(
                row,
                "failed",
                detail=f"{receipt['error'] or ''} {type(exc).__name__} {exc}",
            )

    def reconcile(self):
        for row in list(self.db.execute("select * from attempts where ended is null")):
            try:
                self._receive(row)
            except OSError as exc:
                # A disconnected mount cannot justify a successful disposition.
                # Preserve other lanes and retry the same publication on recovery.
                reason = str(exc)
                if row["reason"] != reason:
                    with self.db:
                        self.log("unavailable", lane=row["lane"], reason=reason)
                        self.db.execute(
                            "update attempts set reason=? where token=?",
                            (reason, row["token"]),
                        )
                if time_ns() >= row["expires"] and row["status"] != "publishing":
                    self.finish(
                        row,
                        "failed"
                        if json.loads(row["grant"])["task"]["exclusive"]
                        else "expired",
                        detail="unreachable at expiry: " + reason,
                    )
            except (TypeError, KeyError, ValueError) as exc:
                self.finish(row, "failed", detail="handoff rejected: " + str(exc))
        if (
            self.row()["mode"] == "drain"
            and not self.db.execute(
                "select 1 from attempts where ended is null"
            ).fetchone()
        ):
            with self.db:
                self.db.execute("update control set mode='paused'")
                self.log("paused")

    def _receive(self, row):
        g = json.loads(row["grant"])
        name = row["lane"]
        base = Path(self.slots[name]["root"])
        notice = self.folder / "notices" / name / row["token"]
        if (
            not self.dev
            and g["task"]["exclusive"]
            and row["status"] == "issued"
            and time_ns() < row["expires"]
            and not notice.exists()
        ):
            return
        job = transport.secure(base / "jobs" / row["token"], base)
        link = self.link(name)
        if row["status"] == "transfer":
            # SQLite may have rolled back after an atomic mailbox rename.
            # Recognize the original grant, never issue a second writer.
            if (
                not (base / "grant").exists()
                or transport.receive(base / "grant", link) != g
            ):
                self.finish(row, "interrupted", detail="transfer stopped before issue")
                return
            with self.db:
                self.db.execute(
                    "update attempts set status='issued',expires=? where token=?",
                    (
                        g["stop"] if g["task"]["exclusive"] else row["expires"],
                        row["token"],
                    ),
                )
                self.log("recovered grant", token=row["token"])
            return
        if row["status"] == "publishing":
            self.publish(row, job)
            return
        expiry = row["expires"]
        if not g["task"]["exclusive"] and (job / "beat").exists():
            beat = transport.receive(job / "beat", link)
            fields(beat, token=row["token"])
            if (row["beat"] or 0) < beat["at"] <= min(expiry, time_ns()):
                expiry = min(g["stop"], beat["at"] + g["lease_ns"])
                with self.db:
                    self.db.execute(
                        "update attempts set beat=?,expires=? where token=?",
                        (beat["at"], expiry, row["token"]),
                    )
        # A pre-expiry absence cannot justify fencing after the clock advances.
        observed = time_ns()
        exclusive = g["task"]["exclusive"]
        if (job / "receipt").exists() and not (exclusive and (job / "fenced").exists()):
            result = transport.receive(job / "receipt", link, timestamp=exclusive)
            fields(
                result,
                grant=digest(g),
                token=row["token"],
                generation=row["generation"],
            )
            require(row["started"] <= result["at"] <= time_ns(), "publication time")
            if exclusive:
                require(row["started"] <= result["written_ns"], "stale receipt")
            if max(result["at"], result.get("written_ns", 0)) <= expiry:
                with self.db:
                    self.db.execute(
                        "update attempts set status='publishing',receipt=? where token=? and ended is null",
                        (encode(result), row["token"]),
                    )
                self.publish(
                    self.db.execute(
                        "select * from attempts where token=?", (row["token"],)
                    ).fetchone(),
                    job,
                )
                return
        if observed >= expiry:
            # A lease never authorizes reuse of an unclosed clean block.
            transport.send(job / "fenced", link, {"token": row["token"]})
            if g["task"]["exclusive"]:
                transport.retain_interruption(self.root, job, g, self.ns)
                if (job / "receipt").exists():
                    # Preserve a late receipt without admitting it.
                    with self.db:
                        self.db.execute(
                            "update attempts set receipt=? where token=?",
                            (
                                encode(
                                    transport.receive(
                                        job / "receipt", link, timestamp=True
                                    )
                                ),
                                row["token"],
                            ),
                        )
                self.finish(
                    row, "failed", detail="expired timing reservation, excluded"
                )
            elif (job / "started").exists():
                # Recover the last durable boundary, never unpublished memory.
                result = {"error": "lease lost", "interruption": True}
                with self.db:
                    self.db.execute(
                        "update attempts set status='publishing',receipt=? where token=?",
                        (encode(result), row["token"]),
                    )
                if any(
                    (job / "n03" / self.ns / digest(g["task"]["unit"])).glob("*.group")
                ):
                    self.publish(
                        self.db.execute(
                            "select * from attempts where token=?", (row["token"],)
                        ).fetchone(),
                        job,
                    )
                else:
                    self.finish(row, "expired", detail="no committed boundary")
            else:
                self.finish(row, "expired", detail="lease lapsed before start")

    def step(self):
        self.reconcile()
        if self.row()["mode"] != "running":
            return []
        self.configure()
        return self.schedule()
