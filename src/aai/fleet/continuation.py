"""One-way transition of the original controller at a quiescent N03 boundary."""

import json
import os
import sqlite3
from contextlib import closing
from time import time_ns

from .. import admission, campaign, sealed
from ..design import read_design, require
from ..evidence import read, unique
from ..journal import Journal, encode, private_dir, sync_directory
from ..lineage import digest, fields, pins
from ..plan import plan
from ..worker import Worker
from . import (
    authority,
    bridge,
    budget,
    extension,
    graph,
    legacy,
    policy,
    successor,
    transport,
)

FILE = "continuation.json"


def _linked(target, previous):
    require(target.resolve() != previous.resolve(), "distinct successor root required")
    old = authority.activation(previous / "fleet")
    permit = authority.activation(target / "fleet")
    fields(
        permit,
        namespace="production",
        run=old["run"],
        plan=old["plan"],
        operator_sha256=old["operator_sha256"],
        policy_sha256=old["policy_sha256"],
        dispatcher_uid=old["dispatcher_uid"],
        policy_uid=old["policy_uid"],
        code=budget.code(),
    )
    require(
        old["code"] != permit["code"]
        and "google_controller" in permit
        and permit["google_controller"] == old["google_controller"],
        "unapproved producer or controller change",
    )
    parent = authority.recorded(previous)
    authority.check_clock(parent, old)
    fields(permit["continuation"], previous_clock=parent, predecessor_code=old["code"])
    return permit


def bind_clock(target, previous):
    """Prepare a separate candidate journal without opening a new study."""
    permit = _linked(target, previous)
    clock = authority.amended_clock(permit)
    require(
        permit["continuation"]["issued_ns"] <= time_ns() < campaign.limit(clock),
        "continuation outside authority",
    )
    journal = Journal(private_dir(target), "production", create=True)
    require(journal.secret != Journal(previous, "production").secret, "separate keys")
    data = encode(clock)
    transport.put(journal.base / "clock", journal.sign(data) + data)
    fields(campaign.require_clock(target), **clock)
    return clock


def validate(folder, doc, *, live):
    """Check a transition under the exact deployment and historical authorities."""
    permit = authority.activation(folder)
    clock = authority.amended_clock(permit)
    prior = doc["prior"]
    fields(
        doc,
        namespace="production",
        clock=clock,
        run=permit["run"],
        code=permit["code"],
        approved=True,
        paid=False,
        purpose="n03-transition-v2",
        anchor=digest(prior["tables"]),
    )
    fields(
        prior,
        activation=prior["clock"]["activation"],
        namespace="production",
        plan=permit["plan"],
        code=permit["continuation"]["predecessor_code"],
        clock=permit["continuation"]["previous_clock"],
        records=digest(prior["comparison"]),
    )
    if extension.present(folder):
        change = extension.read(folder, permit)
        fields(change["epoch"], transition=digest(doc))
        fields(
            change,
            predecessor=doc["code"],
            code=budget.code(),
            producer=budget.producer(),
        )
        require(not live, "cannot replay initial transition")
    else:
        require(doc["code"] == budget.code(), "unauthorized version")
    require(prior["code"] != doc["code"], "unchanged producer")
    fields(
        doc["bridge"],
        schema="aai-bridged-n03-v2",
        origin=digest(prior),
        implementation=admission._implementation(),
        recovery_producer=budget.producer(),
    )
    require(
        set(doc["bridge"]["records"]) == set(prior["comparison"]),
        "unattested inherited evidence",
    )
    pins(doc["predecessor_source"], doc["anchor"])
    if live:
        proof = budget.approved(folder, "binding")
        cap = policy._capacity(folder, permit, proof, time_ns())
        fields(doc, resources=cap)
        require(
            policy._lanes(permit, proof, cap, folder=folder)
            == budget.approved(folder, "lanes"),
            "unapproved operating placement",
        )
        require(
            cap["admissions"].items() <= doc["bridge"]["admissions"].items(),
            "placement without a fresh admission",
        )
    return doc


def load(root):
    """Historical reads verify both signatures without reviving an expired window."""
    folder = root / "fleet"
    if not (folder / FILE).exists():
        if (root / "n03/production/clock").exists():
            require(
                "continuation" not in authority.recorded(root), "missing transition"
            )
        return None
    data = json.loads((folder / FILE).read_bytes(), object_pairs_hook=unique)
    doc = successor._signed(folder, *(bytes.fromhex(v) for v in data))
    fields(doc, clock=authority.recorded(root))
    return validate(folder, doc, live=False)


def reader(root, study, case, journal, *, readonly=False, doc=None, package=None):
    direct, imported = Worker, bridge.BridgeWorker
    if package is not None:
        from .resident import Resident, ResidentBridge

        require(not readonly, "independent readers cannot use producer caches")
        direct, imported = Resident, ResidentBridge

    def owner(cls, *args, **kwargs):
        worker = cls(*args, **kwargs)
        if package is not None:
            worker.package = package
        return worker

    if journal.namespace != "production":
        return owner(direct, study, case, journal, readonly=readonly)
    if doc is None:
        doc = load(root)
    member = f"{case.dataset}/{case.model}/{case.seed}"
    if doc and any(r["member"] == member for r in doc["prior"]["comparison"].values()):
        decision = (
            read(admission.decision_path(root, (case.dataset, case.model, case.seed)))
            if readonly
            else case.decision
        )
        return owner(
            imported,
            study,
            case,
            journal,
            root,
            doc["prior"]["comparison"],
            decision=decision,
            readonly=readonly,
            transition=doc,
        )
    return owner(direct, study, case, journal, readonly=readonly)


def transfer(root, job, grant, source, target):
    """Send only the signed transition and the member's original immutable seed."""
    if source.namespace != "production" or not (root / "fleet" / FILE).exists():
        return 0
    doc = load(root)
    fields(grant, namespace="production", code=budget.code())
    key = grant["admission"]
    pins(key)
    lane = job.parent.parent
    cache = transport.secure(lane / "cache" / key, lane)
    cached = transport.secure(cache / FILE, cache)
    size = 0
    if not cached.exists():
        size += transport.put(cached, (root / "fleet" / FILE).read_bytes())
    destination = transport.secure(job / "fleet" / FILE, job)
    transport._link(cached, destination)
    for record in doc["prior"]["comparison"].values():
        if record["member"] == grant["task"]["member"]:
            require(
                doc["bridge"]["admissions"][record["member"]] == key,
                "unqualified input",
            )
            path = source.base / "immutable" / record["admission"]
            size += transport._cached_group(source, target, path, cache)
            break
    return size


def check(controller):
    """A missing switch marker cannot reopen a successor or its predecessor."""
    if controller.dev:
        return
    db = controller.db
    names = {
        r[0] for r in db.execute("select name from sqlite_master where type='table'")
    }
    require("retired" not in names, "predecessor controller retired")
    doc = load(controller.root)
    require(("continuation" in names) == (doc is not None), "uncommitted transition")
    if doc:
        fields(
            db.execute("select * from continuation where id=1").fetchone(),
            identity=digest(doc),
            anchor=doc["anchor"],
            previous=doc["prior"]["code"],
        )
        controller.continuation = doc
    change = extension.epoch(db, controller.folder)
    if change:
        require(doc is not None, "missing original transition")
        fields(change, code=controller.version, predecessor=doc["code"])


def _prepared(journal, context):
    """Only locally authenticated results of both scientific readers are reusable."""
    folder = transport.secure(journal.base / "verified-imports", journal.base)
    selected = {}
    for path in folder.glob("*.json"):
        item = transport.receive(path, journal.secret)
        fields(item, schema="aai-import-readback-v1")
        key = item["record"]["key"]
        require(path.stem == digest(key), "misplaced import record")
        if item["context"] == context:
            selected[key] = item
    return selected


def _proof(owner, key, saved, seed, context):
    record = owner.original[key]
    unit = owner.units[key]
    if (
        saved is None
        or saved["context"] != context
        or saved["record"] != record
        or saved["seed"] != seed
        or saved["admission"] != owner.case.key
        or saved["version"] != owner.version
    ):
        return None
    require(
        record["parents"] == {p: owner.original[p]["seal"] for p in unit.parents},
        "changed inherited parents",
    )
    expected = digest(
        [
            "aai-verified-import-v2",
            digest(record),
            owner.case.key,
            owner.version,
            record["seal"],
        ]
    )
    require(saved["proof"] == expected, "changed import proof")
    return expected


def _inputs(archive, target, prior, context, prepared, *, subset=False):
    """One member at a time under the successor's sealed numerical identities."""
    journal = Journal(target, "production")
    study = read_design()
    clock = authority.recorded(target)
    proofs = {}
    admitted = {}
    versions = {}
    members = {r["member"] for r in prior["comparison"].values()}
    requalified = authority.activation(target / "fleet").get("platform_check", {})
    if "probe_only" in requalified:
        require(
            members.isdisjoint(requalified["members"]),
            "cannot requalify a previously started history",
        )
    for ident in study.roster("diagnosis"):
        member = "/".join(map(str, ident))
        if subset and member not in members:
            continue
        if not admission.decision_path(target, ident).exists():
            require(member not in members, "unqualified accepted member")
            continue
        case = sealed.open_case(target, ident)
        decision = read(admission.decision_path(target, ident))
        fields(decision, clock=clock)
        admitted[member] = case.key
        if member in members:
            owner = bridge.BridgeWorker(
                study,
                case,
                journal,
                archive,
                prior["comparison"],
                decision=decision,
                readonly=True,
                previous_clock=prior["clock"],
            )
            cache = {}
            seed = owner.journal.previous.observed[owner.projection].hex()
            for key, record in owner.original.items():
                unit = owner.units[key]
                require(
                    record["complete"] or unit.family == "isolated",
                    "finish continuous history under the original producer",
                )
                # A partially staged import must repeat every duplicate and
                # mixed-sibling check against the current destination journal.
                staged = journal.folder(unit).exists()
                proof = (
                    None
                    if staged
                    else _proof(owner, key, prepared.get(key), seed, context)
                )
                if proof is None:
                    owner.read(unit, cache, partial=not record["complete"])
                    proof = owner.proofs[key]
                    # New or extended isolated siblings supersede only the cached
                    # comparison. Every original group and attempt remains intact.
                    path = journal.base / "verified-imports" / (digest(key) + ".json")
                    transport.send(
                        transport.secure(path, journal.base),
                        journal.secret,
                        {
                            "schema": "aai-import-readback-v1",
                            "context": context,
                            "seed": seed,
                            "record": record,
                            "admission": case.key,
                            "version": owner.version,
                            "proof": proof,
                        },
                    )
                proofs[key] = proof
        else:
            owner = Worker(study, case, journal, readonly=True)
        versions[member] = owner.version
    require(set(proofs) == set(prior["comparison"]), "unqualified predecessor operands")
    return {
        "schema": "aai-bridged-n03-v2",
        "origin": digest(prior),
        "records": proofs,
        "implementation": admission._implementation(),
        "recovery_producer": budget.producer(),
        "admissions": admitted,
        "versions": versions,
    }


def _review(archive, target, source, pin, timeout, *, anchor=None, selected=None):
    permit = _linked(target, archive)
    context = digest([pin, permit, authority.recorded(target)])
    prepared = _prepared(Journal(target, "production"), context)
    prior = legacy.predecessor(
        archive,
        source,
        pin,
        timeout,
        compare=True,
        prepared=prepared,
        selected=selected,
    )
    if selected is None:
        require(anchor == digest(prior["tables"]), "unrecognized predecessor ledger")
    else:
        require(set(prior["comparison"]) == set(selected), "incomplete closed subset")
    imports = _inputs(
        archive, target, prior, context, prepared, subset=selected is not None
    )
    return permit, prior, imports


def precompute(archive, target, source, pin, timeout, done):
    """Inspect an independently retained map of closed controls and originals.

    This produces no placement or authority. The paused full ledger, actual
    dependency bytes and all memberships are reconciled afresh at transition.
    """
    require(done, "empty background review")
    campaign.require_clock(target)
    _, _, imports = _review(archive, target, source, pin, timeout, selected=done)
    return imports


def proposal(archive, target, source, pin, timeout, anchor):
    """Produce the exact unsigned transition from a separately retained position."""
    pins(pin, anchor)
    permit, prior, imports = _review(
        archive, target, source, pin, timeout, anchor=anchor
    )
    doc = _statement(target, permit, prior, imports, pin, anchor)
    return validate(target / "fleet", doc, live=True)


def _statement(target, permit, prior, imports, pin, anchor):
    cap = budget.approved(target / "fleet", "capacity")
    return {
        "namespace": "production",
        "run": permit["run"],
        "code": permit["code"],
        "prior": prior,
        "bridge": imports,
        "resources": cap,
        "predecessor_source": pin,
        "anchor": anchor,
        "clock": campaign.require_clock(target),
        "approved": True,
        "paid": False,
        "purpose": "n03-transition-v2",
    }


def _import(archive, target, doc):
    """Copy the original group payloads unchanged, replacing only the local MAC."""
    old = Journal(archive, "production")
    current = Journal(target, "production")
    # Preserve the verification chain without copying any private signing
    # key. The successor never validates historical lanes as current grants.
    folder = archive / "fleet"
    destination = current.base / "predecessor"
    for name in authority.chain(folder):
        transport.put(destination / name, (folder / name).read_bytes())
    for pin, expected in doc["prior"]["placements"].items():
        pins(pin, expected)
        transport.relay(old, current, "approval/" + pin)
        sample = transport.receive(current.base / "approval" / pin, current.secret)
        require(digest(sample) == expected, "changed historical placement")
        pins(sample["placement"])
        for collection, name in (
            ("measurements", pin),
            ("placements", sample["placement"]),
        ):
            for ext in (".json", ".sig"):
                path = folder / collection / (name + ext)
                transport.put(destination / collection / path.name, path.read_bytes())
    from ..recovery.detached import _previous

    _previous(current, doc)
    units = plan(read_design())
    seeds = set()
    for key, record in doc["prior"]["comparison"].items():
        u = units[key]
        if record["admission"] not in seeds:
            transport.relay(old, current, "immutable/" + record["admission"])
            seeds.add(record["admission"])
        transport.ledger(old, current, u)
        for g, _, _ in record["groups"]:
            transport.relay(old, current, old.path(u, g).relative_to(old.base))


def _fence(db, doc):
    """Retire the original database without rewriting a single original row."""
    identity = digest(doc)
    db.execute("begin immediate")
    require(
        digest(legacy._tables(db)) == doc["anchor"], "different predecessor position"
    )
    state = db.execute("select mode,code,assessment from control").fetchone()
    require(
        tuple(state) == ("paused", doc["prior"]["code"], None)
        and not db.execute("select 1 from attempts where ended is null").fetchone(),
        "old controller still owns grants",
    )
    db.execute("create table if not exists retired(id primary key,identity)")
    db.execute("insert or ignore into retired values(1,?)", (identity,))
    require(
        db.execute("select identity from retired where id=1").fetchone()[0] == identity,
        "different committed successor",
    )
    for table, verb in (("control", "update"), ("attempts", "insert")):
        db.execute(f"""create trigger if not exists retired_{table}
          before {verb} on {table} begin select raise(abort,'retired producer'); end""")


def install(archive, previous, target, source, timeout, authorization, anchor):
    """Install under both writer locks. An interrupted final rename recovers forward."""
    from .handoff import _lock

    folder = target / "fleet"
    doc = successor._signed(folder, *authorization)
    pins(anchor)
    require(doc["anchor"] == anchor, "unretained anchor")
    identity = digest(doc)
    current = folder / "control.sqlite"
    old = previous / "fleet/control.sqlite"
    permit = _linked(target, previous)
    authority.controller_ledger(permit, folder)
    require(
        os.getuid() == permit["dispatcher_uid"]
        and old.is_file()
        and previous != archive,
        "invalid installation authority",
    )
    with (
        _lock(previous / "fleet/controller.lock", old=True),
        _lock(folder / "controller.lock"),
    ):
        if current.exists():
            with closing(
                sqlite3.connect(current.as_uri() + "?mode=ro", uri=True)
            ) as db:
                require(
                    db.execute(
                        "select identity from continuation where id=1"
                    ).fetchone()[0]
                    == identity
                    and load(target) == doc,
                    "different successor present",
                )
            return identity
        pending = folder / ("switch-" + identity + ".sqlite")
        with closing(sqlite3.connect(old)) as db:
            if not pending.exists():
                validate(folder, doc, live=True)
                # Requalify only changed inputs. Both controller histories, all
                # packet MACs, current admissions and the independent anchor
                # remain mandatory even after a complete background review.
                approval, prior, imports = _review(
                    archive,
                    target,
                    source,
                    doc["predecessor_source"],
                    timeout,
                    anchor=anchor,
                )
                require(
                    doc
                    == _statement(
                        target,
                        approval,
                        prior,
                        imports,
                        doc["predecessor_source"],
                        anchor,
                    ),
                    "unverified proposal",
                )
                _import(archive, target, doc)
                transport.put(folder / FILE, encode([v.hex() for v in authorization]))
                # The read-only snapshot already contains all original ledgers.
                # Publish the prepared DB only after the predecessor is retired.
                stage = folder / ("preparing-" + identity + ".sqlite")
                with (
                    closing(
                        sqlite3.connect(
                            (archive / "fleet/control.sqlite").as_uri() + "?mode=ro",
                            uri=True,
                        )
                    ) as src,
                    closing(sqlite3.connect(stage)) as dest,
                ):
                    src.backup(dest)
                    require(
                        digest(legacy._tables(dest)) == anchor, "changed ledger copy"
                    )
                    with dest:
                        dest.execute(
                            "create table continuation(id primary key,identity,anchor,previous)"
                        )
                        dest.execute(
                            "insert into continuation values(1,?,?,?)",
                            (identity, anchor, doc["prior"]["code"]),
                        )
                        dest.execute("update control set code=?", (doc["code"],))
                stage.replace(pending)
                sync_directory(folder)
            require(load(target) == doc, "changed transition before switch")
            with closing(
                sqlite3.connect(pending.as_uri() + "?mode=ro", uri=True)
            ) as check_db:
                require(
                    check_db.execute(
                        "select identity from continuation where id=1"
                    ).fetchone()[0]
                    == identity,
                    "different pending database",
                )
            # A completed retirement is irreversible. Recover its prepared
            # copy forward, but never start a fresh switch under a stale permit.
            if not db.execute(
                "select 1 from sqlite_master where type='table' and name='retired'"
            ).fetchone():
                validate(folder, doc, live=True)
                campaign.require_clock(target)
            with db:
                _fence(db, doc)
            pending.replace(current)
            sync_directory(folder)
        return identity


def _positions(db, doc, jobs, change=None):
    """Match the original cumulative trajectories and disjoint successor siblings."""
    prior = doc["prior"]
    generations = dict(prior["generations"])
    if doc["namespace"] == "production":
        history_rows = db.execute(
            "select * from attempts order by rowid limit ?",
            (sum(generations.values()),),
        )
        require(
            legacy.row_seal(history_rows) == prior["tables"]["attempts"],
            "prior disposition changed",
        )
    accepted = set(prior["done"])
    expected = {
        k: {g: p for g, p, _ in r["groups"]} for k, r in prior["comparison"].items()
    }
    targets = {k: t for k, t in jobs.items() if not t["exclusive"]}
    history = []
    for row in db.execute(
        "select rowid as ordinal,* from attempts order by id,generation"
    ):
        k = row["id"]
        if k not in targets:
            require(k in jobs, "foreign task")
            continue
        t = targets[k]
        g = json.loads(row["grant"], object_pairs_hook=unique)
        prior_generation = prior["generations"].get(k, 0)
        if row["generation"] <= prior_generation:
            require(g["code"] == prior["code"], "changed old execution")
            continue
        require(
            k not in accepted
            and row["generation"] == generations.get(k, 0) + 1
            and row["ended"] is not None,
            "missing or unclosed generation",
        )
        generations[k] = row["generation"]
        fields(
            g,
            token=row["token"],
            generation=row["generation"],
            code=(
                change["code"]
                if change and row["ordinal"] >= change["epoch"]["release_row"]
                else doc["code"]
            ),
            namespace=doc["namespace"],
            lane=row["lane"],
        )
        observed = expected.setdefault(t["unit"], {})
        isolated = t["family"] == "isolated"
        groups = [i for i in t["groups"] if not isolated or i not in observed]
        fields(g["task"], **(t | {"groups": groups}))
        status = row["status"]
        require(
            status in ("continued", "interrupted", "expired", "accepted"),
            "unresolved position",
        )
        values = legacy._disposition(
            row,
            g,
            {
                "issued_ns": g.get("issued_ns", row["started"]),
                "expires_ns": g["decision_until"],
            },
        )
        require(
            set(values) <= set(groups)
            and (
                isolated
                or row["receipt"] is None
                or (
                    list(values) == groups[: len(values)]
                    and observed.items() <= values.items()
                )
            ),
            "noncontiguous continuation",
        )
        observed.update(values)
        require(
            (status == "accepted") == all(i in observed for i in t["groups"]),
            "inconsistent disposition",
        )
        if status == "accepted":
            accepted.add(k)
        history.append(
            [
                digest(g),
                row["started"],
                row["expires"],
                row["ended"],
                status,
                digest(json.loads(row["receipt"] or "null")),
                values,
                row["reason"],
            ]
        )
    inventory = set()
    for key, state, generation, raw in db.execute(
        "select id,state,generation,remaining from tasks"
    ):
        if key in targets:
            inventory.add(key)
            require(
                key in accepted
                and state == "accepted"
                and generation == generations[key]
                and json.loads(raw) == [],
                "incorrect final ownership",
            )
    require(
        accepted == set(targets) == inventory
        and set(generations) == accepted
        and {t["unit"] for t in targets.values()} == set(expected),
        "incomplete final inventory",
    )
    return expected, digest(history)


def assessment(root, doc, review):
    """Bind the physical controller cut to the revalidated scientific tables."""
    jobs = graph.compile_plan()
    db_path = root / "fleet/control.sqlite"
    with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("begin")
        fields(
            db.execute("select * from continuation where id=1").fetchone(),
            identity=digest(doc),
            anchor=doc["anchor"],
            previous=doc["prior"]["code"],
        )
        change = extension.epoch(db, root / "fleet")
        expected, history = _positions(db, doc, jobs, change)
    require(
        expected == review.observations
        and review.imports == doc["bridge"]["records"]
        and len(expected) == len(review.tables) == 1342
        and len(review.admitted) == 50
        and not review.errors
        and not review.withheld
        and doc["bridge"]["admissions"].items() <= review.admissions.items(),
        "unreconciled mixed evidence",
    )
    return {
        **({"operating": digest(change), "release": change["code"]} if change else {}),
        "transition": digest(doc),
        "anchor": doc["anchor"],
        "successor_history": history,
        "positions": digest(expected),
        "admissions": review.admissions,
        "producer": doc["code"],
        "legacy": doc["prior"]["code"],
        "diagnosis": review.diagnosis,
    }


def verification(root, report, *, original):
    """The ordinary assessment seal commits both versions on every recovery route."""
    if "continuation" not in report["clock"]:
        require("continuation" not in report, "foreign continuation")
        return
    record = report["continuation"]
    fields(report["status"], admitted=50, verified=1342, withheld=0)
    require(len(record["admissions"]) == 50, "missing admitted recovery operands")
    pins(
        record["transition"],
        record["anchor"],
        record["positions"],
        record["successor_history"],
        record["producer"],
        record["legacy"],
        record["diagnosis"],
        *record["admissions"].values(),
    )
    if original:
        doc = load(root)
        folder = root / "fleet"
        if extension.present(folder):
            change = extension.read(folder, authority.activation(folder))
            fields(record, operating=digest(change), release=change["code"])
        else:
            require(
                not {"operating", "release"} & record.keys(),
                "foreign operating extension",
            )
        fields(report, clock=doc["clock"])
        fields(
            record,
            transition=digest(doc),
            anchor=doc["anchor"],
            producer=doc["code"],
            legacy=doc["prior"]["code"],
        )
        require(
            doc["bridge"]["admissions"].items() <= record["admissions"].items(),
            "changed admission cohort",
        )
