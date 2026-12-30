"""One local SQLite transition authority, with generation-specific POSIX mailboxes.

Adapts the author's v1.3 scheduler, capacity, dispatch journal and accounting rules
to the course DAG. Agent processes never connect to the controller database.
"""

import json
import secrets
import signal
import sqlite3
from contextlib import closing, contextmanager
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
from . import authority, budget, graph, physical, review, standing, storage, transport
from .deadline import check_write, writes_before

_COSTS = (
    "transfer",
    "readback",
    "transfer_interrupted",
    "incomplete_io",
    "handoff yield",
    "capture",
    "verification startup",
    "verification submitted",
    "verification",
    "verification lost",
    "verification discarded",
    "revalidation",
    "commit",
    "receipt",
)

SCHEMA = f"""
CREATE TABLE handoff(token PRIMARY KEY,failures,next_ns,detail);
CREATE TABLE requests(sequence INTEGER PRIMARY KEY,cut,identity UNIQUE,body,until_ns,state);
CREATE TABLE progress(epoch);
INSERT INTO progress VALUES(0);
CREATE TABLE control(mode,namespace,code,assessment,start);
CREATE TABLE approvals(sequence INTEGER PRIMARY KEY,identity UNIQUE,manifest);
CREATE TABLE delivery(sequence,lane,decision,opened_ns,cutoff_ns,PRIMARY KEY(sequence,lane));
CREATE TABLE tasks(id PRIMARY KEY,state,generation,ready,remaining,release);
CREATE TABLE attempts(token PRIMARY KEY,id,generation,lane,grant,started,expires,
    status,beat,receipt,output,reason,ended, UNIQUE(id,generation));
CREATE UNIQUE INDEX one_live ON attempts(lane) WHERE ended IS NULL;
CREATE TABLE recovery_publications(token PRIMARY KEY,signature BLOB NOT NULL);
CREATE TABLE events(seq INTEGER PRIMARY KEY,at,event,detail);
CREATE TRIGGER charge AFTER INSERT ON events
WHEN NEW.event IN {_COSTS}
BEGIN UPDATE progress SET epoch=epoch+1; END;
CREATE TRIGGER reserve AFTER INSERT ON attempts BEGIN UPDATE progress SET epoch=epoch+1; END;
CREATE TRIGGER transition AFTER UPDATE OF ended,grant,status,output ON attempts BEGIN UPDATE progress SET epoch=epoch+1; END;
CREATE TRIGGER obligation AFTER UPDATE ON tasks BEGIN UPDATE progress SET epoch=epoch+1; END;
CREATE TRIGGER phase AFTER UPDATE OF assessment ON control BEGIN UPDATE progress SET epoch=epoch+1; END;
"""


class _Boundary(Exception):
    """Interrupt synchronous work without treating it as invalid evidence."""


@contextmanager
def _controller_window(end):
    """Bound one serial operation inside the existing process supervisor."""
    if end is None:
        yield
        return

    def expired(*_):
        # A transport reader may handle ordinary OSError and TimeoutError.
        raise _Boundary("controller window elapsed")

    require(not signal.getitimer(signal.ITIMER_REAL)[0], "controller timer busy")
    old = signal.signal(signal.SIGALRM, expired)
    try:
        remaining = end - time_ns()
        if remaining <= 0:
            expired()
        signal.setitimer(signal.ITIMER_REAL, max(1e-6, remaining / 1e9))
        with writes_before(end):
            yield
    except TimeoutError:
        if time_ns() >= end:
            expired()
        raise
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def _delivery_stop(grant):
    return min(
        grant["stop"],
        grant.get("decision_until", grant["stop"]),
        grant.get("transfer_until", grant["stop"]),
    )


def _placement(slot):
    """Do not resize an active partition by substituting a new capacity trial."""
    return digest(
        {
            k: slot[k]
            for k in (
                "root",
                "boot",
                "cpu",
                "core",
                "threads",
                "runtime",
                "memory",
                "scratch",
                "bandwidth",
                "trial",
                *(("launch", "members", "role") if "launch" in slot else ()),
            )
        }
    )


def status(root):
    path = root / "fleet/control.sqlite"
    if not path.is_file():
        return {
            "clock": "present"
            if (root / "n03/production/clock").exists()
            else "unstarted",
            "controller": "absent",
        }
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
            "pending_review_ns": db.execute(
                """select (select max(0,?-json_extract(body,'$.created_ns')) from requests where state='pending' order by sequence desc limit 1)""",
                (time_ns(),),
            ).fetchone()[0],
            "charged_ns": db.execute(
                "select coalesce(sum(ended-started),0) from attempts"
            ).fetchone()[0],
            "withheld": db.execute(
                "select id,reason from attempts where status in ('failed','unresolved')"
            ).fetchall(),
            "handoffs": db.execute(
                "select a.id,a.generation,a.status,h.failures,h.next_ns,h.detail from attempts a join handoff h on a.token=h.token where a.ended is null"
            ).fetchall(),
            "review": db.execute(
                "select sequence,state,identity,until_ns from requests order by sequence desc limit 1"
            ).fetchone(),
            "wait": db.execute(
                "select at,event,detail from events where event in ('wait','invalid authority','wait deadline','review accepted') order by seq desc limit 1"
            ).fetchone(),
            "latest": db.execute(
                "select at,event,detail from events where event!='controller' order by seq desc limit 1"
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
                if (root / "fleet/operator.pem").exists():
                    db.execute(
                        "update requests set state='withdrawn' where state in ('pending','approved')"
                    )
            elif action in ("resume", "close"):
                require(mode == "paused", "owners must drain first")
                from . import extension

                if (
                    extension.present(root / "fleet")
                    or db.execute(
                        "select 1 from sqlite_master where type='table' and name='operating'"
                    ).fetchone()
                ):
                    change = extension.epoch(db, root / "fleet")
                    config = budget.approved(root / "fleet", "lanes")
                    fields(
                        config,
                        allocation=digest(change),
                        code=budget.code(),
                        evidence=digest(budget.approved(root / "fleet", "capacity")),
                    )
            else:
                raise ValueError("control verb")
            if action == "resume":
                action = "running"
            elif action == "close":
                if (
                    db.execute("select namespace from control").fetchone()[0]
                    == "production"
                ):
                    from .elapsed import observe

                    clock = authority.recorded(root)
                    now = time_ns()
                    observe(db, clock, now)
                    observe(db, clock, now, final=True)
                    atomic(root / "n03/production/closed", encode({"at": now}))
                action = "closed"
            db.execute("update control set mode=?", (action,))
            db.execute(
                "insert into events(at,event,detail) values(?,?,?)",
                (time_ns(), action, "{}"),
            )
    finally:
        db.close()


@contextmanager
def readonly(database, config, jobs):
    """Use the same cut reducer on a consistent, read-only view of the local ledger."""
    c = Controller.__new__(Controller)
    c.config, c.graph = config, jobs
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        c.db = db
        db.row_factory = sqlite3.Row
        db.execute("begin")
        fields(c.row(), code=config["code"], namespace=config["namespace"])
        yield c


def snapshot(root):
    """Check a drained physical snapshot without starting a controller."""
    config = budget.approved(root / "fleet", "lanes")
    fields(config, namespace="production", code=budget.code())
    with readonly(root / "fleet/control.sqlite", config, graph.compile_plan()) as c:
        from . import extension

        change = extension.epoch(c.db, root / "fleet")
        if change:
            fields(config, allocation=digest(change))
        cut = c.cut()
        require(
            c.row()["mode"] == "paused" and not cut["running"], "undrained snapshot"
        )
        # A placement can change without altering a task identity. Preserve
        # the evidence for every approved wave, including superseded placements.
        evidence = {
            row[0]
            for row in c.db.execute(
                "select distinct json_extract(cast(manifest as text),'$.evidence') from approvals"
            )
        }
        return cut, evidence | {config["evidence"]}


class Controller:
    def __init__(self, root, development=False, *, create=False):
        self.root = private_dir(root)
        self.folder = self.root / "fleet"
        self.dev = development
        self.ns = "development" if development else "production"
        self.graph = graph.compile_plan(development)
        self.version = budget.code()
        self.plan_id = digest(self.graph)
        self.reviewed = (
            not self.dev or (self.folder / "development-review.json").is_file()
        )
        self.study = read_design()
        self.units = plan(self.study)
        self.reader = None
        self.standing = None
        self.config = {}
        self.leases = {}
        self.journal = Journal(root, self.ns)
        path = self.folder / "control.sqlite"
        require(path.is_file() != create, "controller initialization")
        if not self.dev and authority.single(self.folder):
            permit = authority.activation(self.folder)
            authority.check_clock(authority.recorded(self.root), permit)
            authority.controller_ledger(permit, self.folder if create else path)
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
        from .continuation import check

        check(self)
        self.configure()
        if self.standing:
            # The live ledger may predate incremental standing dispatch.
            self.db.executescript("""
                create table if not exists captures(token text primary key, size integer not null,
                    body blob not null, mac blob not null);
                create index if not exists pending_state on tasks(state,id,ready);
                create index if not exists pending_attempts on attempts(id,generation)
                    where ended is null;
                create index if not exists resident_lane on attempts(lane,started desc)
                    where status in ('captured','accepted');
            """)

    def row(self):
        return self.db.execute("select * from control").fetchone()

    def log(self, event, **detail):
        cursor = self.db.execute(
            "insert into events(at,event,detail) values(?,?,?)",
            (time_ns(), event, json.dumps(detail)),
        )
        if event in ("transfer", "readback", "capture"):
            self._payload_seq = cursor.lastrowid
        return cursor.lastrowid

    def _interruption(self, event, token, elapsed, **detail):
        # A mount can fail on exit after its payload was committed. The
        # single writer performs at most one payload operation per meter.
        # Check the row on failure only, since a timer can roll back its insert.
        if self._payload_seq is not None:
            row = self.db.execute(
                """select detail from events where seq=? and event in ('transfer','readback','capture')
                   and json_extract(detail,'$.token')=?""",
                (self._payload_seq, token),
            ).fetchone()
            if row:
                committed = json.loads(row["detail"])
                elapsed -= committed["elapsed_ns"]
                for key in (
                    "installed_bytes",
                    "received_bytes",
                    "read_bytes",
                    "reused_bytes",
                    "rpc_sent",
                    "rpc_received",
                    "rpc_retransmissions",
                ):
                    if key in detail and key in committed:
                        detail[key] = max(0, detail[key] - committed[key])
                if getattr(self, "verification", None) is not None:
                    # Exclude committed inline subphases from an interrupted
                    # mount. Detached service can overlap the writer.
                    elapsed -= self.db.execute(
                        """select coalesce(sum(json_extract(detail,'$.elapsed_ns')),0)
                        from events where seq>? and json_extract(detail,'$.token')=? and
                        (event in ('revalidation','commit') or
                        (event='verification' and json_extract(detail,'$.submission') is null))""",
                        (self._payload_seq, token),
                    ).fetchone()[0]
                detail["payload_seq"] = self._payload_seq
        with self.db:
            self.log(event, token=token, elapsed_ns=elapsed, **detail)

    def configure(self):
        stamp = tuple(
            (p.stat().st_ino, p.stat().st_ctime_ns, p.stat().st_mtime_ns)
            for p in [self.folder / "lanes.json"]
            + (
                []
                if self.dev
                else [
                    self.folder / name
                    for name in ("lanes.sig", *authority.chain(self.folder))
                ]
            )
        )
        if self.standing:
            stamp += tuple(
                (p.stat().st_ino, p.stat().st_ctime_ns, p.stat().st_mtime_ns)
                for p in (self.folder / "capacity.json", self.folder / "capacity.sig")
            )
        if stamp == getattr(self, "stamp", None):
            return
        config = (
            read(self.folder / "lanes.json")
            if self.dev
            else budget.approved(self.folder, "lanes")
        )
        fields(config, namespace=self.ns, code=self.version)
        roster = {}
        if "standing" in config:
            require(not self.dev, "standing placement requires operator and policy")
            delegation = standing.load(self.folder, config)
            if "allocation" in config:
                from . import extension

                operating = extension.epoch(self.db, self.folder)
                fields(config, allocation=digest(operating))
                roster = operating.get("expansion", {})
        else:
            delegation = None
        if config == self.config:
            self.standing = delegation
            self.stamp = stamp
            return
        slots = config["slots"]
        if not self.dev:
            from .preparation import check_lanes

            clock = authority.recorded(self.root)
            require(
                config.get("profile") == clock.get("profile"),
                "changed authorization profile",
            )
            if "profile" in clock:
                fields(config, clock=clock)

            check_lanes(self.root, slots)
        graph.capacity(slots)
        # Do not probe a timing host on restart or capacity refresh.
        paths = [Path(s["root"]) for s in slots.values()]
        require(
            all(p.is_absolute() and ".." not in p.parts for p in paths),
            "absolute lane roots",
        )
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
                and (
                    s["provider"] == ("development" if self.dev else "google")
                    or (
                        s["provider"] == "slices"
                        and (entry := roster.get(s["host_id"])) is not None
                        and entry["host"]["provider"] == "slices"
                        and entry["boot"] == s["boot"]
                        and name in entry["templates"]
                    )
                )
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
        for lane, raw in self.db.execute(
            "select lane,grant from attempts where ended is null"
        ):
            g = json.loads(raw)
            if "placement" in g:
                require(
                    g["placement"] == _placement(slots[lane]),
                    "changed active lane",
                )
            if delegation:
                standing.retain(self.folder, config, delegation, g)
        self.standing = delegation
        self.to_advance = None
        self.stamp = stamp
        self.config, self.slots = config, slots
        self.cached = None
        self.awaiting = None
        self.retry_ns = None

    def link(self, name):
        return (self.folder / "keys" / name).read_bytes()

    def cut(self):
        epoch = self.db.execute("select epoch from progress").fetchone()[0]
        if getattr(self, "cached", None) and self.cached[0] == epoch:
            return self.cached[1]
        from collections import Counter

        reservations = {}
        retained = Counter()
        diagnostic = Counter()
        intrinsic = []
        references = set()
        for row in self.db.execute(
            "select id,started,grant,status,ended,reason from attempts"
        ):
            t = self.graph[row["id"]]
            g = json.loads(row["grant"])
            if row["ended"] is None:
                groups = json.loads(
                    self.db.execute(
                        "select remaining from tasks where id=?", (row["id"],)
                    ).fetchone()[0]
                )
                count = (
                    len(groups)
                    if t["exclusive"] or t["family"] == "isolated"
                    else min(len(groups), g.get("chunk") or len(groups))
                )
                reservations[row["id"]] = {
                    "assignment": digest(g),
                    "charge": {}
                    if row["status"] == "captured"
                    else g.get("charge", {}),
                    **({"captured": True} if row["status"] == "captured" else {}),
                    "started": row["started"],
                    "collect_until": g.get("collect_until", g["stop"]),
                    "stop": g["stop"],
                    "boot": g["boot"],
                    "stratum": g.get("stratum"),
                    "count": count,
                    "decision": g.get("authority", g["decision"]),
                }
            else:
                for h, v in g.get("charge", {}).items():
                    amount = v["retained"]
                    # After an interruption even the temporary copy can remain
                    # allocated. No reclamation follows merely from lease loss.
                    if row["status"] not in ("accepted", "continued") or row["reason"]:
                        amount += v["temporary"]
                    retained[h] += amount
                    if not t["exclusive"]:
                        diagnostic[h] += amount
                if t["exclusive"] and row["status"] == "accepted":
                    if t["audits"]:
                        references.add(row["id"][:3])
                    if row["reason"]:
                        intrinsic.append(row["id"])
        done = {
            r["id"]: digest(json.loads(r["output"]))
            for r in self.db.execute(
                "select id,output from attempts where status='accepted'"
            )
        }
        result = {
            "done": done,
            "running": dict(
                self.db.execute("select id,lane from attempts where ended is null")
            ),
            "assessment": self.row()["assessment"],
            "eligible_minimal": {
                k: json.loads(v)["eligible"]
                for k, v in self.db.execute(
                    "select id,output from attempts where status='accepted' and id like 'R%'"
                )
                if self.graph[k]["family"] == "minimal"
            },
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
                for (k,) in self.db.execute(
                    "select id from tasks where state in ('failed','unresolved')"
                )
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
            "capacity": digest(
                {k: self.config[k] for k in ("namespace", "slots", "code")}
            ),
            "partial": {
                k: json.loads(v)
                for k, v in self.db.execute(
                    "select id,remaining from tasks where generation>0 and state!='accepted'"
                )
            },
        }

        result["io_failures"] = [
            list(r)
            for r in self.db.execute("""select json_extract(detail,'$.token'),count(*),sum(json_extract(detail,'$.elapsed_ns'))
            from events where event in ('transfer_interrupted','incomplete_io') group by 1 order by 1""")
        ]
        costs = []
        for record in self.db.execute(f"""select event,count(*),
                sum(json_extract(detail,'$.elapsed_ns')),sum(json_extract(detail,'$.bytes')),
                count(json_extract(detail,'$.queue_ns')) filter(where event='verification'),
                sum(json_extract(detail,'$.queue_ns')) filter(where event='verification')
            from events where event in {_COSTS} group by event order by event"""):
            costs.append(list(record[:4]))
            if record[4]:
                result["verification_queue"] = {
                    "observed": record[4],
                    "elapsed_ns": record[5],
                }
        unresolved = [
            k
            for (k,) in self.db.execute(
                "select id from tasks where state='unresolved' order by id"
            )
        ]
        if unresolved:
            result["unresolved"] = unresolved
        result.update(
            disturbances=dict(
                self.db.execute(
                    "select id,count(*) from attempts where status='disturbed' group by id"
                )
            ),
            reservations=reservations,
            retained=dict(retained),
            references=sorted(references),
            intrinsic=sorted(intrinsic),
            charged_ns=self.db.execute(
                "select coalesce(sum(ended-started),0) from attempts"
            ).fetchone()[0],
            costs=costs,
        )
        if result["assessment"] and self.config.get("settlement"):
            result["diagnostic_nominal"] = dict(diagnostic)
            result["settlement"] = self.config["settlement"]
        if getattr(self, "standing", None):
            inventory = physical.retained(self)
            if inventory:
                result["physical"] = inventory
                result["nominal_retained"] = dict(retained)
                result["retained"].update(
                    {k: v["retained"] for k, v in inventory.items()}
                )
        if not self.db.in_transaction:
            self.cached = epoch, result
        return result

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
        from .continuation import reader

        unit = self.units[t["unit"]]
        if self.reader is None or self.reader[0] != unit.member:
            start = monotonic_ns()
            self.reader = None
            try:
                if self.dev:
                    w = campaign.worker(self.study, self.root, unit, True)
                else:
                    case = open_case(
                        self.root, (unit.dataset, unit.model, unit.training_seed)
                    )
                    w = reader(
                        self.root,
                        self.study,
                        case,
                        self.journal,
                        readonly=True,
                        doc=getattr(self, "continuation", None),
                    )
                self.reader = unit.member, w
            finally:
                with self.db:
                    self.log(
                        "reader",
                        key=t["key"],
                        loaded=self.reader is not None,
                        elapsed_ns=monotonic_ns() - start,
                    )
        return self.reader[1]

    def clock(self):
        if self.dev:
            record = read(self.folder / "development-review.json")
            fields(record, namespace="development")
            return record["clock"]
        return campaign.require_clock(self.root)

    def wait(self, reason, change):
        message = (reason, change)
        if getattr(self, "waiting", None) != message:
            self.waiting = message
            with self.db:
                self.log("wait", reason=reason, requires=change)

    def admit(self, at, offers):
        return review.admit(self, offers, self.clock(), at)

    def _proposal(self, deferred=None):
        from .policy import timing

        if self.standing and self.reviewed:
            standing.advance(self)
        else:
            changed = (
                self.db.execute(
                    "select count(*) from attempts where ended is not null"
                ).fetchone()[0],
                self.row()["assessment"],
            )
            if getattr(self, "changed", None) != changed:
                self.advance()
                self.changed = changed
        if (
            self.row()["mode"] != "running"
            or not self.db.execute(
                "select 1 from tasks where state='ready' limit 1"
            ).fetchone()
        ):
            return []
        at = time_ns()
        if self.reviewed:
            epoch = self.db.execute("select epoch from progress").fetchone()[0]
            if getattr(self, "awaiting", None):
                last, ref, until = self.awaiting
                if (
                    epoch == last
                    and at < until
                    and (self.folder / "pending.json").exists()
                    and not (self.folder / "responses" / (ref + ".json")).exists()
                ):
                    return []
                self.awaiting = None
        active = {
            r["lane"]: json.loads(r["grant"])
            for r in self.db.execute(
                "select lane,grant from attempts where ended is null and status!='captured'"
            )
        }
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
                    n = self.db.execute(
                        "select count(*) from tasks where state='ready'"
                    ).fetchone()[0]
                    self.log("wait", reasons=reason, ready=n)
                self.idle = reason
            return []
        for lane, slot in free.items():
            last = self.db.execute(
                """select grant from attempts where lane=? and status in ('captured','accepted')
                   order by started desc limit 1""",
                (lane,),
            ).fetchone()
            if last:
                previous = json.loads(last[0])
                t = previous["task"]
                free[lane] = slot | {"resident": t["member"]}
                if (
                    previous.get("resident_width", 1) > 1
                    and self.standing
                    and previous.get("standing") == self.standing["identity"]
                ):
                    free[lane]["siblings"] = t["unit"], t["profile"]
        if self.standing and self.reviewed:
            for lane, blocked in (deferred or {}).items():
                if lane in free:
                    free[lane] = free[lane] | {"deferred": blocked}
            return standing.plan(self, at, free)
        measured = {}
        for key, payload, output in self.db.execute(
            "select id,grant,output from attempts where status='accepted' and id like 'R%'"
        ):
            if self.graph[key]["family"] == "minimal":
                for position in json.loads(output)["eligible"]:
                    measured.setdefault((key[:3], position[-1]), set()).add(
                        json.loads(payload)["stratum"]
                    )
        ready = []
        for r in self.db.execute(
            "select * from tasks where state='ready' order by ready,id"
        ):
            t = self.graph[r["id"]]
            groups = json.loads(r["remaining"])
            if t["family"] == "isolated":
                t = t | {"groups": groups}
            if t["family"] == "profile":
                t = t | {
                    "strata": sorted(measured.get((t["key"][:3], t["key"][-1]), set()))
                }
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
        budget_doc = None
        if not self.dev:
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
        delegated = self.config.get("profile") == authority.PROFILE
        self.next_open = budget.COURSE_END
        grants, idle = graph.place(
            ready,
            free,
            busy,
            at,
            opening=delegated and not self.row()["assessment"],
            timing=timing(self, at, free) if delegated else None,
        )
        with self.db:
            if idle or not grants:
                reason = idle or {"all": "busy, absent or reserved"}
                if getattr(self, "idle", None) != reason:
                    self.log("wait", reasons=reason, ready=len(ready))
                    self.idle = reason
        if not grants:
            return []
        if self.standing:
            require(self.dev and not self.reviewed, "unsigned production placement")
            budget_doc = standing.proposal(self, grants, at)
        elif self.reviewed:
            budget_doc = self.admit(at, grants)
            if budget_doc is None:
                row = self.db.execute(
                    "select identity,until_ns,state from requests order by sequence desc limit 1"
                ).fetchone()
                if row["state"] == "pending":
                    self.awaiting = epoch, row["identity"], row["until_ns"]
                self.wait(
                    "awaiting current review",
                    "signed response before the request cutoff",
                )
                return []
            grants = {name: r["key"] for name, r in budget_doc["wave"].items()}
            if any(
                r["stop"] + r["collection_ns"]
                >= getattr(self, "supervise_until", budget.COURSE_END)
                for r in budget_doc["wave"].values()
            ):
                self.wait(
                    "short supervision interval",
                    "extend the dispatch session before issue",
                )
                return []
            if not all(
                name in free
                and key in self.ready
                and not graph.reason(self.ready[key], free[name], time_ns())
                for name, key in grants.items()
            ):
                with self.db:
                    self.db.execute(
                        "update requests set state='withdrawn' where sequence=?",
                        (budget_doc["sequence"],),
                    )
                self.wait("placement changed", "review remaining eligible lanes")
                return []
            self.waiting = None
        return grants, budget_doc

    def schedule(self):
        # A standing offer is conditional on the physical reservation. Recompute
        # the matching after a rejected edge, retaining every committed owner.
        self._volume_cut = None
        issued = []
        deferred = {}
        self.compatible_wait = None
        while True:
            count = sum(map(len, deferred.values()))
            delayed = self._schedule_pass(issued, deferred)
            if not self.standing or sum(map(len, deferred.values())) == count:
                if delayed is not None and not issued:
                    raise delayed
                return issued

    def _schedule_pass(self, issued, deferred):
        from .policy import Replan

        # A pending collection also protects against a slow placement probe,
        # proposal check or local approval read. Delivery has its own guard.
        boundary = self._next_collection()
        if boundary is not None and time_ns() >= boundary:
            return
        try:
            with _controller_window(boundary):
                proposal = self._proposal(deferred)
        except _Boundary:
            return
        if not proposal:
            return
        grants, budget_doc = proposal
        delayed = None
        schedules = set()
        for lane, key in grants.items() if self.standing else sorted(grants.items()):
            if self.standing and getattr(self, "readback", None):
                from . import capture

                if issued and self.readback.active:
                    capture.supervise(self)
                    capture.drain(self)
                if capture.transferring(self):
                    return
            t = self.ready[key]
            if t.get("reference"):
                require(key[:3] not in schedules, "duplicate reference writer")
                schedules.add(key[:3])
            try:
                issued.append(self.claim(lane, t, budget_doc))
            except Replan as exc:
                delayed = exc
                if self.standing and self.reviewed:
                    deferred.setdefault(lane, set()).add(key)
                with self.db:
                    self.log("dispatch deferred", key=key, lane=lane, reason=str(exc))
                if self.standing and self.reviewed:
                    return delayed
                continue
            except physical.CapacityHeld as exc:
                if self.standing and self.reviewed:
                    if (
                        not exc.lane_unavailable
                        and exc.charge
                        and t["member"] == standing.numerics.COMPATIBLE
                    ):
                        self.compatible_wait = exc.charge["controller"]
                    blocked = deferred.setdefault(lane, set())
                    blocked.add(key)
                    if exc.lane_unavailable:
                        blocked.update(self.slots[lane]["allowed"])
                    elif exc.charge is not None:
                        # Only equivalent envelopes on this lane share the
                        # same measured volume failure. Recheck all others.
                        blocked.update(
                            k
                            for k in self.slots[lane]["allowed"]
                            if storage.charge(self.slots[lane], self.graph[k])
                            == exc.charge
                        )
                with self.db:
                    self.log("allocation deferred", key=key, lane=lane, reason=str(exc))
                if self.standing and self.reviewed:
                    return delayed
                continue
            except (OSError, ValueError, KeyError) as exc:
                with self.db:
                    self.log("blocked", key=key, lane=lane, reason=str(exc))
                    if self.config.get("profile") == authority.PROFILE:
                        self.db.execute(
                            "update control set mode='drain' where mode='running'"
                        )
                    if self.reviewed and not isinstance(exc, OSError):
                        self.db.execute(
                            "update requests set state='withdrawn' where sequence=?",
                            (budget_doc["sequence"],),
                        )
                return
        return delayed

    def present(self, name, at):
        slot = self.slots[name]
        try:
            with transport.mounted(Path(slot["root"]), self.ns) as base:
                return self._online(name, private_dir(base), slot)
        except OSError:
            return False

    def _online(self, name, base, slot):
        file = base / "online"
        try:
            if not file.exists() or (file.parent / "stop").exists():
                return False
            record = transport.receive(file, self.link(name))
            if "launch" in slot:
                from . import numerics

                fields(record, launch=numerics.identity(name, slot))
            elif "launch" in record:
                return False
            # Legacy wave reconciliation binds a fixed registration with only
            # the heartbeat time mutable. Volume telemetry belongs to standing grants.
            self.leases[name] = (
                record
                if self.standing
                else {
                    k: v for k, v in record.items() if k not in ("allocation", "free")
                }
            )
            return (
                record["boot"] == slot["boot"]
                and record["code"] == self.version
                and record["runtime"] == slot["runtime"]
                and 0 <= time_ns() - record["at"] < slot["lease_ns"]
            )
        except (OSError, ValueError, TypeError, KeyError):
            return False

    def _next_collection(self):
        return self.db.execute(
            """select min(case when status='captured'
                      then json_extract(cast(grant as text),'$.collect_until')
                      else json_extract(cast(grant as text),'$.stop') end)
               from attempts where ended is null"""
        ).fetchone()[0]

    def claim(self, lane, t, doc):
        """Arm delivery before any projection, qualification or generation change."""
        from . import policy

        boundary = self._next_collection()
        now = time_ns()
        if boundary is not None and now >= boundary:
            raise policy.Replan("collection due before preparation")
        transfer = None
        if self.reviewed:
            require(
                doc
                and doc["slots"] == self.slots
                and doc["wave"][lane]["key"] == t["key"],
                "changed placement",
            )
            offer = doc["wave"][lane]
            end = min(offer["stop"] - doc["reserve_ns"], doc["expires_ns"])
            if doc.get("profile") == authority.PROFILE:
                # The controller is the sole writer of live reservations.
                if self.standing:
                    from . import standing

                    active = standing.cut(self)["reservations"]
                else:
                    active = {
                        k: json.loads(raw)
                        for k, raw in self.db.execute(
                            "select token,grant from attempts where ended is null"
                        )
                    }
                prior = self.db.execute(
                    "select * from delivery where sequence=? and lane=?",
                    (doc["sequence"], lane),
                ).fetchone()
                transfer = policy.transfer_cutoff(
                    doc, lane, {"reservations": active}, now, prior=prior
                )
                end = min(end, transfer)
        else:
            end = self.slots[lane]["until_ns"] - 10**9
        if boundary is not None:
            end = min(end, boundary)
        token = secrets.token_hex(16)
        try:
            with _controller_window(end):
                # Persist the approved interval before processing the
                # manifest or loading a reader, even without a generation.
                if transfer is not None and prior is None and not self.standing:
                    with self.db:
                        prior = self.db.execute(
                            """insert into delivery
                               select a.sequence,?,a.identity,?,? from approvals a
                               join requests r using(sequence)
                               where a.sequence=? and r.state='approved'
                               returning decision""",
                            (lane, now, transfer, doc["sequence"]),
                        ).fetchone()
                        require(prior, "missing delivery approval")
                decision = (
                    (doc["standing"] if self.standing else digest(doc))
                    if self.reviewed
                    else None
                )
                if transfer is not None and not self.standing:
                    require(prior["decision"] == decision, "changed delivery decision")
                    check_write()
                return self._claim(lane, t, doc, transfer, token, decision)
        except _Boundary as exc:
            # Delivery may already be visible. Reconcile the original token
            # before scheduling again, including after a lost acknowledgment.
            if self.db.execute(
                "select 1 from attempts where token=?", (token,)
            ).fetchone():
                raise TimeoutError("dispatch interrupted after reservation") from exc
            if transfer is not None and time_ns() >= transfer:
                # A measured overrun needs a revised bound. Reissuing the same
                # proposal would keep repeating an expensive cold read.
                raise TimeoutError("delivery limit reached before reservation") from exc
            raise policy.Replan("collection due before reservation") from exc

    def _claim(self, lane, t, doc, transfer, token, decision):
        slot = self.slots[lane]
        deadline = slot["until_ns"]
        grant = {
            "token": token,
            "task": t,
            "lane": lane,
            "namespace": self.ns,
            "boot": slot["boot"],
            "cpu": slot["cpu"],
            "placement": _placement(slot),
            "runtime": slot["runtime"],
            "code": self.version,
            "lease_ns": slot["lease_ns"],
            "decision": None,
        }
        if t["exclusive"]:
            seal = slot["releases"][t["member"]]
            require(t["prior"] in (None, seal), "changed replacement conditions")
            grant.update(stratum=slot["stratum"], release=seal)
            if self.reviewed:
                store = Store(self.root, self.ns)
                scope = gates._release(store, seal)["scope"]
                require(scope == doc["scopes"][lane], "changed recovery scope")
                if not self.dev:
                    gates.placement(store, scope, slot)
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
        if self.standing:
            grant["transfer_until"] = transfer
            standing.bind(self, grant, doc)
        elif self.reviewed:
            if transfer is not None:
                grant["transfer_until"] = transfer
            budget.fresh(doc, time_ns(), doc["cut_id"])
            offer = doc["wave"][lane]
            grant.update(
                authority=decision,
                decision=None if self.dev and t["exclusive"] else decision,
                sequence=doc["sequence"],
                cut_id=doc["cut_id"],
                decision_until=doc["expires_ns"],
                stop=offer["stop"],
                collect_until=offer["stop"] + offer["collection_ns"],
                charge=storage.charge(slot, t),
            )
        else:
            grant.update(stop=deadline - 10**9, collect_until=deadline)
        require(time_ns() < grant["stop"], "close reserve")
        measured = (
            physical.prepare(self, grant)
            if self.standing and not t["exclusive"]
            else None
        )
        with self.db:
            self.db.execute("begin immediate")
            require(self.row()["mode"] == "running", "paused")
            k = t["key"]
            if self.reviewed:
                review.valid_issue(self, grant, time_ns())
            check_write()
            gen = self.db.execute(
                "update tasks set state='active',generation=generation+1 where id=? and state='ready' returning generation",
                (k,),
            ).fetchone()
            require(gen, "stale readiness")
            grant["generation"] = gen[0]
            if getattr(self, "standing", None) and not t["exclusive"]:
                physical.reserve(self, grant, measured)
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
        return read(standing.member_path(self.root, t["member"]))["runtime"]

    def dispatch(self, g):
        # Only the initial dispatch owns a separate interruption meter.
        # A retry runs under the handoff's existing mount and meter.
        self._payload_seq = None
        start = monotonic_ns()
        with transport.meter() as stats:
            try:
                with transport.mounted(
                    Path(self.slots[g["lane"]]["root"]), self.ns
                ) as base:
                    self._dispatch(g, base)
            except (OSError, _Boundary):
                self._interruption(
                    "transfer_interrupted", g["token"], monotonic_ns() - start, **stats
                )
                raise

    def _dispatch(self, g, base):
        if self.reviewed:
            require(
                g["collect_until"]
                < getattr(self, "supervise_until", budget.COURSE_END),
                "short supervision",
            )
            review.valid_issue(self, g, time_ns())
        private_dir(base)
        job = transport.secure(base / "jobs" / g["token"], base)
        job.mkdir(parents=True, mode=0o700, exist_ok=True)
        start = monotonic_ns()
        size = transport.transfer(self.root, job, g, self.ns)
        with self.db:
            self.db.execute("begin immediate")
            require(
                self.row()["mode"] == "running" and time_ns() < g["stop"], "draining"
            )
            changed = self.db.execute(
                "update attempts set status='issued',expires=? where token=? and generation=? and status='transfer' and ended is null",
                (
                    g["stop"]
                    if g["task"]["exclusive"]
                    else min(g["stop"], time_ns() + g["lease_ns"]),
                    g["token"],
                    g["generation"],
                ),
            )
            require(changed.rowcount == 1, "lost transfer reservation")
            elapsed = monotonic_ns() - start
            if self.reviewed:
                self.clock()
                self.configure()
                require(budget.code() == self.version, "changed code at issue")
                review.valid_issue(self, g, time_ns())
            if g["task"]["exclusive"]:
                # Make a possibly visible reservation quiet even across a
                # crash just after the mailbox rename. Never reissue it.
                self.db.commit()
                self.db.execute("begin immediate")
                require(self.row()["mode"] == "running", "paused before delivery")
                if self.reviewed:
                    review.valid_issue(self, g, time_ns())
            transport.send(base / "grant", self.link(g["lane"]), g)
            self.log(
                "transfer",
                token=g["token"],
                bytes=size,
                elapsed_ns=elapsed,
                **transport.traffic(),
            )
            self.log("delivered", token=g["token"])

    def finish(
        self,
        row,
        state,
        *,
        detail=None,
        output=None,
        remaining=None,
        release=None,
        guard=None,
    ):
        if guard is not None:
            commit_start = monotonic_ns()
        with self.db:
            self.db.execute("begin immediate")
            token = row["token"]
            if guard is not None and not guard(row):
                return False
            current = self._active(row)
            if current is None or any(
                current[k] != row[k] for k in ("status", "expires", "beat")
            ):
                return False
            now = time_ns()
            grant = json.loads(current["grant"])
            if (
                "standing" in grant
                and state in ("accepted", "continued", "interrupted")
                and now < transport.deadline(grant)
            ):
                self.configure()
                standing.check(self, grant, now, collecting=True)
                now = time_ns()
            if now >= transport.deadline(grant):
                state, output, remaining, release = "unresolved", None, None, None
                detail = "collection cutoff reached, retain pending evidence"
            require(
                self.db.execute(
                    "update attempts set ended=?,status=?,output=?,reason=? where token=? and generation=? and status=? and ended is null",
                    (
                        now,
                        state,
                        encode(output),
                        detail,
                        token,
                        row["generation"],
                        row["status"],
                    ),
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
            if state == "accepted" and getattr(self, "to_advance", None) is not None:
                self.to_advance.add(row["id"])
        if guard is not None:
            with self.db:
                self.log(
                    "commit", token=token, elapsed_ns=monotonic_ns() - commit_start
                )

        if json.loads(row["grant"]).get("physical"):
            self._volume_cut = None
            physical.settle(self)

    def publish(self, row, job):
        # A duplicate notification may refer to a previously completed generation.
        current = self.db.execute(
            "select * from attempts where token=?", (row["token"],)
        ).fetchone()
        require(current is not None, "unknown publication")
        if current["ended"] is not None:
            return
        require(
            current["status"] == row["status"]
            and row["status"] in ("publishing", "captured")
            and current["receipt"] == row["receipt"]
            and current["grant"] == row["grant"],
            "stale publication",
        )
        g = json.loads(row["grant"])
        t = g["task"]
        receipt = json.loads(row["receipt"])
        # Restart uses the captured inode time and the lease at capture.
        # A fenced prefix can only support untimed diagnostic recovery.
        if "fence_ns" in receipt:
            require(
                not t["exclusive"]
                and receipt
                == {
                    "error": "lease lost",
                    "interruption": True,
                    "fence_ns": current["expires"],
                },
                "invalid diagnostic fence",
            )
        else:
            if "launch" in g:
                fields(receipt, launch=g["launch"])
            fields(
                receipt,
                grant=digest(g),
                token=current["token"],
                generation=current["generation"],
            )
            require(
                current["started"] <= min(receipt["at"], receipt["written_ns"])
                and max(receipt["at"], receipt["written_ns"])
                <= current["expires"]
                <= g["stop"],
                "receipt outside captured lease",
            )
        guard = None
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
                pool = getattr(self, "verification", None)
                if g.get("physical") and not receipt["error"]:
                    from . import capture

                    if row["status"] == "publishing":
                        with physical.publication(self, g):
                            capture.stage(self, row, g, job, receipt)
                        return
                    result = capture.verify(self, row, g)
                    if result is None:
                        return
                    size, output, failed, guard = result
                elif pool is not None and (
                    row["token"] in pool.pending or not receipt["error"]
                ):
                    result = pool.diagnostic(row, g, job)
                    if result is None:
                        return
                    size, output, failed, error, guard = result
                    require(error is None, error)
                else:
                    with physical.publication(self, g):
                        size, output, failed = transport.diagnostic(
                            self.root,
                            job,
                            g,
                            self.ns,
                            self._reader(t),
                            fence_ns=receipt.get("fence_ns"),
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
            check_write()
            if guard is None:
                with self.db:
                    self.log(
                        "readback",
                        token=g["token"],
                        bytes=size,
                        elapsed_ns=monotonic_ns() - start,
                        **transport.traffic(),
                    )
            self.finish(
                row,
                state,
                output=output,
                detail=detail,
                remaining=left,
                release=g.get("release"),
                guard=guard,
            )
        except (
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            RuntimeError,
        ) as exc:
            self.finish(
                row,
                "failed",
                guard=guard,
                detail=f"{receipt['error'] or ''} {type(exc).__name__} {exc}",
            )

    def _active(self, row):
        return self.db.execute(
            """select a.* from attempts a join tasks t on a.id=t.id and a.generation=t.generation
               where a.token=? and a.generation=? and a.ended is null and t.state='active'""",
            (row["token"], row["generation"]),
        ).fetchone()

    def _change(self, row, **updates):
        """One compare-and-swap. Never mutate a sealed or superseded attempt."""
        require(
            updates.keys() <= {"status", "expires", "beat", "receipt"}, "handoff update"
        )
        with self.db:
            self.db.execute("begin immediate")
            current = self._active(row)
            if current is None or any(
                current[k] != row[k] for k in ("status", "beat", "expires")
            ):
                return None
            self.db.execute(
                "update attempts set "
                + ",".join(f"{k}=?" for k in updates)
                + " where token=? and generation=? and status=? and ended is null",
                (*updates.values(), row["token"], row["generation"], row["status"]),
            )
            if updates.get("status") == "issued":
                self.log("recovered grant", token=row["token"])
            return self._active(row)

    def _unavailable(self, row, error, *, began=None):
        # The handoff can already have committed a renewal or receipt before
        # transport failed. Neither stale expiry nor EIO proves absence.
        with self.db:
            self.db.execute("begin immediate")
            current = self._active(row)
            if current is None:
                return
            token = current["token"]
            old = self.db.execute(
                "select failures from handoff where token=?", (token,)
            ).fetchone()
            count = old[0] + 1 if old else 1
            g = json.loads(current["grant"])
            delay = (
                0
                if count == 1
                else min(5_000_000_000, 100_000_000 << min(6, count - 2))
            )
            if not g["task"]["exclusive"]:
                delay = min(delay, g["lease_ns"] // 3)
            now = time_ns()
            # A speculative failure must not spend the first due attempt,
            # even if the operation itself crossed the worker stop.
            early = (began if began is not None else now) < g["stop"]
            retry = min(now + delay, g["stop"] if early else transport.deadline(g))
            self.db.execute(
                "insert or replace into handoff values(?,?,?,?)",
                (token, count, retry, str(error)),
            )
            self.log(
                "unavailable",
                lane=current["lane"],
                token=token,
                phase=current["status"],
                reason=str(error),
                next_ns=retry,
                failures=count,
            )

    def _pending(self):
        return self.db.execute(
            """select a.*, h.next_ns from attempts a left join handoff h using(token)
               where a.ended is null
               order by json_extract(cast(a.grant as text),'$.stop'), a.token"""
        ).fetchall()

    def reconcile(self):
        if getattr(self, "readback", None):
            from . import capture

            capture.supervise(self)
        if getattr(self, "standing", None) and not getattr(
            self, "_recovered_allocations", False
        ):
            if self.db.execute(
                "select 1 from sqlite_master where name='allocation'"
            ).fetchone():
                physical.settle(self)
            self._recovered_allocations = True
        if getattr(self, "verification", None) is not None:
            self.verification.parents = None
            self.verification.sweep += 1
            self.verification.discard_inactive()
        # Due collections precede all speculative work, including a transfer
        # retry. Elsewhere capture leases and authenticated receipts first.
        handled = set()
        capture_until = None
        for row in self._pending():
            g = json.loads(row["grant"])
            now = time_ns()
            if now >= transport.deadline(g):
                self.finish(
                    row,
                    "unresolved",
                    detail="collection cutoff reached, retain pending evidence",
                )
                continue
            if row["status"] == "captured":
                # Only the durable inbox now owns this result. The subsequent
                # joint drain handles it, including already due collections.
                continue
            if now >= g["stop"]:
                if not row["next_ns"] or now >= row["next_ns"]:
                    self._handoff(row, transport.deadline(g))
                handled.add(row["token"])
                if self._active(row) is not None:
                    # Only use a backoff gap for metadata, never for a
                    # transfer or for another owner's publication.
                    retry = self.db.execute(
                        "select next_ns from handoff where token=?", (row["token"],)
                    ).fetchone()
                    capture_until = min(
                        transport.deadline(g), retry[0] if retry else now
                    )
                continue
            capture_until = min(capture_until or g["stop"], g["stop"])
            if now >= capture_until:
                break
            # Capture cannot run across the next owner's boundary either.
            if (
                row["status"] in ("transfer", "issued")
                and now >= (row["next_ns"] or 0)
                and not self._handoff(row, capture_until, capture=True)
            ):
                handled.add(row["token"])

        # Read back SQLite after capture. A persisted publishing row has the
        # same priority and bounds whether it arose here or before a restart.
        protected = None
        for row in self._pending():
            g = json.loads(row["grant"])
            now = time_ns()
            due = g["stop"]
            end = transport.deadline(g)
            if now >= end:
                self.finish(
                    row,
                    "unresolved",
                    detail="collection cutoff reached, retain pending evidence",
                )
                continue
            if row["status"] == "captured":
                continue
            if row["token"] not in handled and now >= (row["next_ns"] or 0):
                if now >= due:
                    self._handoff(row, end)
                elif row["status"] == "publishing":
                    # Never bill early verification against another owner.
                    # Use the full collection allowance even for a partial copy.
                    limit = now + (end - due)
                    if protected is None or limit <= protected:
                        self._handoff(row, limit)
                elif row["status"] == "transfer":
                    # A lost delivery acknowledgment still needs a mailbox
                    # check after the delivery limit. Never renew that limit.
                    limit = _delivery_stop(g)
                    if limit <= now:
                        limit = due
                    if protected is None or limit <= protected:
                        self._handoff(row, limit)
            if protected is None and self._active(row) is not None:
                protected = due

        if (
            self.row()["mode"] == "drain"
            and not self.db.execute(
                "select 1 from attempts where ended is null"
            ).fetchone()
        ):
            with self.db:
                self.db.execute("update control set mode='paused'")
                self.log("paused")

    def _handoff(self, row, limit, *, capture=False):
        self._payload_seq = None
        with transport.meter() as stats:
            began = time_ns()
            start = monotonic_ns()
            try:
                with _controller_window(limit):
                    self._receive(row, capture=capture)
                    if capture and getattr(self, "verification", None) is not None:
                        active = self._active(row)
                        if active is not None and (
                            active["status"] == "publishing"
                            or active["beat"] != row["beat"]
                        ):
                            with self.db:
                                self.log(
                                    "receipt",
                                    token=row["token"],
                                    elapsed_ns=monotonic_ns() - start,
                                    renewal=active["beat"] != row["beat"],
                                    captured=active["status"] == "publishing",
                                )
                return True
            except (OSError, _Boundary) as exc:
                elapsed = monotonic_ns() - start
                yielded = isinstance(exc, _Boundary)
                if not yielded:
                    self._unavailable(row, exc, began=began)
                if yielded or any(stats.values()) or not capture:
                    self._interruption(
                        "handoff yield" if yielded else "incomplete_io",
                        row["token"],
                        elapsed,
                        phase=row["status"],
                        **stats,
                    )
            except (
                TypeError,
                KeyError,
                ValueError,
                IndexError,
                RuntimeError,
            ) as exc:
                current = self._active(row)
                if current is not None:
                    self.finish(
                        current, "failed", detail="handoff rejected: " + str(exc)
                    )
        return False

    def _receive(self, row, *, capture):
        if row["status"] == "captured":
            self.publish(row, None)
            return
        pool = getattr(self, "verification", None)
        if pool is not None and row["token"] in pool.pending:
            self.publish(row, None)
            pool.discard_inactive()
            return
        g = json.loads(row["grant"])
        name = row["lane"]
        link = self.link(name)
        notice = self.folder / "notices" / name / row["token"]
        if (
            not self.dev
            and g["task"]["exclusive"]
            and row["status"] == "issued"
            and time_ns() < row["expires"]
        ):
            # Never touch the remote timing host within the bracket.
            if not notice.exists():
                return
            fields(
                transport.receive(notice, link),
                token=row["token"],
                generation=row["generation"],
                grant=digest(g),
            )
        with transport.mounted(Path(self.slots[name]["root"]), self.ns) as base:
            self._collect(row, g, base, link, capture=capture)

    def _collect(self, row, g, base, link, *, capture):
        job = transport.secure(base / "jobs" / row["token"], base)
        if row["status"] == "transfer":
            # SQLite may have rolled back after an atomic mailbox rename.
            # Recognize the original grant, never issue a second writer.
            if (base / "grant").exists() and transport.receive(
                base / "grant", link
            ) == g:
                row = self._change(
                    row,
                    status="issued",
                    expires=g["stop"] if g["task"]["exclusive"] else row["expires"],
                )
                if row is None:
                    return
                if time_ns() < g["stop"]:
                    # A published mailbox ends delivery. The receiver must
                    # obtain a collection window before examining the output.
                    if g["task"]["exclusive"]:
                        return
                    capture = True
            elif self.row()["mode"] != "running" or time_ns() >= _delivery_stop(g):
                self.finish(row, "interrupted", detail="transfer stopped before issue")
                return
            else:
                # The original transfer cutoff includes any earlier copying.
                if not capture:
                    self._dispatch(g, base)
                return
        if row["status"] == "publishing":
            self.publish(row, job)
            return
        require(row["status"] == "issued", "invalid handoff state")
        expiry = row["expires"]
        observed = time_ns()
        exclusive = g["task"]["exclusive"]
        fenced = job / "fenced"
        path = job / "receipt"
        result = (
            transport.receive(path, link, timestamp=True) if path.exists() else None
        )
        if result is not None:
            fields(
                result,
                grant=digest(g),
                token=row["token"],
                generation=row["generation"],
            )
            require(
                row["started"] <= result["at"] <= time_ns()
                and row["started"] <= result["written_ns"],
                "publication time",
            )
        if not exclusive and not fenced.exists():
            beat, expiry = transport.renewal(job, link, g, row, time_ns())
            if beat and encode(beat) != row["beat"]:
                row = self._change(row, beat=encode(beat), expires=expiry)
                if row is None:
                    return
        if (
            result
            and not fenced.exists()
            and max(result["at"], result["written_ns"]) <= expiry
        ):
            row = self._change(row, status="publishing", receipt=encode(result))
            if row is not None and not capture:
                self.publish(row, job)
            return
        if observed < expiry:
            return
        if not fenced.exists():
            transport.send(fenced, link, {"token": row["token"]}, new=True)
        else:
            fields(transport.receive(fenced, link), token=row["token"])
        if exclusive:
            transport.retain_interruption(self.root, job, g, self.ns)
            if result is not None:
                row = self._change(row, receipt=encode(result))
                if row is None:
                    return
            self.finish(row, "failed", detail="expired timing reservation, excluded")
        elif (job / "started").exists():
            # Never import a late suffix as an authorized checkpoint.
            result = {"error": "lease lost", "interruption": True, "fence_ns": expiry}
            row = self._change(row, status="publishing", receipt=encode(result))
            if row is not None and not capture:
                self.publish(row, job)
        else:
            self.finish(row, "expired", detail="lease lapsed before start")

    def wakeup(self, since, until):
        """Keep a past lease from masking a nearer retry or collection."""
        next_at = until
        pool = getattr(self, "verification", None)
        if pool is not None and pool.pending:
            next_at = min(until, since + 100_000_000)
        readers = getattr(self, "readback", None)
        busy = set()
        if readers is not None and readers.active:
            busy = {ch.spec["name"] for ch in readers.active.values()}
            for at in (
                *readers.retry.values(),
                (self.standing or {}).get("renewed_until"),
            ):
                if at and at > since:
                    next_at = min(next_at, at)
        for row in self._pending():
            grant = json.loads(row["grant"])
            boundaries = [grant["stop"], transport.deadline(grant), row["next_ns"]]
            if row["status"] == "captured" and (row["next_ns"] or 0) <= since:
                channel = readers.active.get(row["token"]) if readers else None
                if channel is not None and channel.response is None:
                    boundaries.append(channel.until)
                elif (
                    channel is not None
                    or not busy
                    or any(name not in busy for name in readers.available(self, grant))
                ):
                    # A queued return needs a timer only if a reader could
                    # accept it. A busy peer wakes epoll on response or exit.
                    next_at = min(next_at, since + 100_000_000)
            if row["status"] == "issued":
                boundaries.append(row["expires"])
            elif row["status"] == "transfer":
                boundaries.append(_delivery_stop(grant))
            for boundary in boundaries:
                if boundary and since < boundary < next_at:
                    next_at = boundary
        return next_at

    def step(self):
        # Aggregate scans between ledger changes. Sleep and asynchronous
        # decision latency do not occupy the serial dispatcher.
        before = self.db.total_changes
        start = monotonic_ns()
        self.reconcile()
        collected = monotonic_ns()
        try:
            if getattr(self, "standing", None):
                from . import capture

                start_read = monotonic_ns()
                capture.drain(self)
                collected += monotonic_ns() - start_read
                if capture.transferring(self):
                    return []
            return self._issue()
        finally:
            self.busy_ns = getattr(self, "busy_ns", 0) + monotonic_ns() - start
            self.collection_ns = getattr(self, "collection_ns", 0) + collected - start
            if self.db.total_changes != before:
                with self.db:
                    self.log(
                        "controller",
                        elapsed_ns=self.busy_ns,
                        collection_ns=self.collection_ns,
                    )
                self.busy_ns = self.collection_ns = 0

    def _issue(self):
        if self.row()["mode"] != "running":
            return []
        if self.config.get("profile") != authority.PROFILE:
            self.configure()
            return self.schedule()
        import subprocess

        from . import policy

        try:
            self.configure()
            if not self.standing and not policy.poll(self):
                return []
            if getattr(self, "retry_ns", None):
                epoch = self.db.execute("select epoch from progress").fetchone()[0]
                if epoch == self.deferred_epoch and time_ns() < self.retry_ns:
                    return []
                self.retry_ns = None
            return self.schedule()
        except policy.Replan as exc:
            self.awaiting = None
            self.retry_ns = exc.retry_ns
            self.deferred_epoch = self.db.execute(
                "select epoch from progress"
            ).fetchone()[0]
            with self.db:
                self.db.execute(
                    "update requests set state='superseded' where state in ('pending','approved')"
                )
                self.log("scheduling delay", reason=str(exc), retry_ns=exc.retry_ns)
            return []
        except (
            ValueError,
            TypeError,
            KeyError,
            OSError,
            RuntimeError,
            sqlite3.Error,
            subprocess.SubprocessError,
        ) as exc:
            with self.db:
                self.db.execute("update control set mode='drain' where mode='running'")
                self.db.execute(
                    "update requests set state='withdrawn' where state in ('pending','approved')"
                )
                self.log(
                    "invalid authority",
                    reason=str(exc),
                    requires="reconcile before resume",
                )
            return []
