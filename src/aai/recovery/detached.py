"""Operator-attested isolation and append-only authority for a restored copy."""

import json
import os
from hashlib import sha256
from pathlib import Path

from ..design import require
from ..evidence import read, unique
from ..fleet import authority, budget
from ..lineage import digest, fields, pins
from .store import Store


def single(clock):
    return clock.get("profile") == authority.PROFILE


def originals(folder):
    """Public verification material only. Private decision keys never transfer."""
    return [
        folder / (name + suffix)
        for name in ("lanes", "preparer", "capacity")
        for suffix in (".json", ".sig")
    ]


def _archived(folder, clock, name, pin, trust=None):
    """Authenticate with the placement's own enrollment, even after rotation."""
    pins(pin)
    collection = "measurements" if name == "capacity" else "placements"
    base = folder / collection / pin
    pair = [base.with_suffix(suffix) for suffix in (".json", ".sig")]
    require(
        not base.parent.is_symlink()
        and all(p.is_file() and not p.is_symlink() for p in pair),
        "missing or redirected placement evidence",
    )
    raw, sig = (p.read_bytes() for p in pair)
    if name == "lanes":
        # Before authentication this flag can only demand the stricter path.
        claim = json.loads(raw, object_pairs_hook=unique)
        trust = authority.placement_trust(
            folder, pin, standing="standing" in claim or "enrollment" in claim
        )
    record = authority.verify(trust, name, raw, sig)
    fields(record, clock=clock)
    require(digest(record) == pin, "substituted placement evidence")
    return trust, record


def _history(folder, journal, clock, evidence, *, standing=()):
    """Verify each distinct placement once, including its non-issuing measurement."""
    from ..fleet.transport import receive

    history = {}

    def add(pin, expected=None):
        pins(pin)
        sample = receive(journal.base / "approval" / pin, journal.secret)
        fields(sample, phase="approval", evidence=pin)
        if expected is None:
            trust, lanes = _archived(folder, clock, "lanes", sample["placement"])
        else:
            placement, trust, lanes = expected
            fields(sample, placement=placement)
        _, cap = _archived(folder, clock, "capacity", pin, trust)
        fields(lanes, evidence=pin, slots=cap["slots"])
        fields(
            cap,
            binding=digest(budget.approved(trust, "binding")),
            protected=True,
            paid=False,
        )
        require(
            ("standing" in lanes) == ("standing" in cap)
            and lanes.get("enrollment") == cap.get("enrollment"),
            "placement and capacity enrollments differ",
        )
        if "standing" in lanes:
            fields(lanes, standing=digest(cap["standing"]))
            fields(cap, pricing="diagnosis")
        history[pin] = digest(sample)

    for placement in standing:
        trust, lanes = _archived(folder, clock, "lanes", placement)
        add(lanes["evidence"], (placement, trust, lanes))
    for pin in evidence:
        if pin not in history:
            add(pin)
    return history


def _previous(journal, transition):
    """Authenticate inherited measurements under their original signed clock."""
    prior = transition["prior"]
    folder = journal.base / "predecessor"
    permit = authority.activation(folder)
    authority.check_clock(prior["clock"], permit)
    require(
        digest(permit) == prior["activation"]
        and digest(budget.approved(folder, "binding")) == prior["proof"]
        and permit["code"] == prior["code"],
        "different historical trust chain",
    )
    history = _history(folder, journal, prior["clock"], prior["versions"])
    require(history == prior["placements"], "changed historical placement samples")
    return history


def _placements(primary, clock, evidence):
    """Separate prior waves, current waves, and standing diagnostic placements."""
    folder = primary.root / "fleet"
    if "continuation" not in clock:
        return _history(folder, primary.journal, clock, evidence)

    import sqlite3
    from contextlib import closing

    from ..fleet import continuation

    transition = continuation.load(primary.root)
    fields(transition, clock=clock)
    prior = _previous(primary.journal, transition)
    current = evidence.difference(prior)
    # Standing grants bind an approved lane identity without appending a
    # wave to the historical approvals table. Include superseded lanes too.
    with closing(
        sqlite3.connect((folder / "control.sqlite").as_uri() + "?mode=ro", uri=True)
    ) as db:
        lanes_used = db.execute("""
            select distinct json_extract(cast(grant as text),'$.standing')
            from attempts where json_type(cast(grant as text),'$.standing') is not null
        """)
        records = _history(
            folder, primary.journal, clock, current, standing=(p for (p,) in lanes_used)
        )
    require(not prior.keys() & records.keys(), "mixed placement identity")
    return prior | records


def inventory(primary, publication, target):
    """Reconstruct the drained cut from the snapshot, without a running controller."""
    from ..fleet.controller import snapshot
    from . import host, workload

    folder = primary.root / "fleet"
    boot = host._boot() if target is None else target.get("isolation")["primary_boot"]
    pins(boot)
    clock = primary.clock()
    for name in ("binding", "preparer", "capacity"):
        fields(budget.approved(folder, name), clock=clock)
    permit = authority.activation(folder)
    binding = budget.approved(folder, "binding")
    require(
        boot == binding["boots"][authority.role(permit, "controller")],
        "different primary boot",
    )
    cut, evidence = snapshot(primary.root)
    cut = cut | {"publication": publication}
    trace, *arms = workload.exercise()
    require(
        not cut["running"]
        and not cut["reservations"]
        and not cut.get("unresolved")
        and cut["assessment"] == digest(primary.get("assessment"))
        and trace in cut["done"]
        and "R08/1" in cut["done"]
        and sorted(cut["eligible_minimal"]["R08/1"]) == sorted(arms),
        "drained cut or physical obligations missing",
    )
    return {
        "profile": authority.PROFILE,
        "primary_boot": boot,
        "placement_history": _placements(primary, clock, evidence),
        "cut": cut,
        "chain": {
            path.name: sha256(path.read_bytes()).hexdigest()
            for path in [
                *(folder / name for name in authority.chain(folder)),
                *originals(folder),
            ]
        },
    }


def evidence(folder, proof, visible, now):
    """Verify the operator's evidence files and reconcile observed device visibility."""
    permit = authority.activation(folder)
    clock = proof["clock"]
    fields(
        proof, purpose="isolation", activation=digest(permit), operator_attested=True
    )
    fields(clock, activation=digest(permit))
    restore = permit["hosts"][proof["host_id"]]
    fields(restore, role="restore")
    binding = budget.approved(folder, "binding")
    fields(binding, clock=clock)
    pins(proof["primary_boot"], proof["boot"])
    if "google_controller" in permit:
        selected = permit["google_controller"]
        require(
            proof["primary_boot"] == selected["boot"]
            and selected["ledger_disk"] in proof["primary_disks"],
            "unrecognized primary controller or disk",
        )
    require(
        proof["boot"] != proof["primary_boot"]
        and proof["boot"] not in binding["boots"].values()
        and proof["expires_ns"] <= min(restore["until_ns"], clock["hard_ns"]),
        "wrong restoration host or window",
    )
    record = read(folder / "disconnection.json", proof["disconnection"])
    fields(
        record,
        host_id=proof["host_id"],
        boot=proof["boot"],
        primary_boot=proof["primary_boot"],
        primary_disks=proof["primary_disks"],
        restored_disks=proof["restored_disks"],
        visible_disks=sorted(visible),
        primary_network_unreachable=True,
        primary_storage_unavailable=True,
        manifest=proof["manifest"],
    )
    require(
        clock["start_ns"] <= record["observed_ns"] <= proof["issued_ns"] <= now,
        "disconnection evidence time",
    )
    for name in ("hosts", "volumes", "disconnect", "nonvisibility"):
        path = folder / "isolation-evidence" / name
        pin = record["records"][name]
        pins(pin)
        require(
            path.is_file()
            and not path.is_symlink()
            and path.stat().st_size > 0
            and sha256(path.read_bytes()).hexdigest() == pin,
            "missing or changed isolation evidence",
        )


def permissions(paths, outputs):
    """Require kernel-enforced read-only inputs, even for the owner."""
    # A writable nested mount would escape the read-only directory check.
    trees = [p for p in paths if p.is_dir()]
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        p = Path(line.split()[4])
        require(
            p in paths or not any(p.is_relative_to(t) for t in trees),
            "nested mount under a restored original",
        )
    require(
        all(os.statvfs(p).f_flag & os.ST_RDONLY for p in paths)
        and all(
            not os.statvfs(p).f_flag & os.ST_RDONLY and os.access(p, os.W_OK)
            for p in outputs
        ),
        "read-only original paths and writable detached outputs required",
    )


def runtime(store, pin):
    permit = authority.activation(store.root / "fleet")
    host = permit["hosts"][store.get("isolation")["host_id"]]
    require(pin in host["runtimes"], "unapproved restored runtime")


def _scope(store, doc):
    """Tie both decisions to the restored source, and the second to the released trace."""
    scope = doc["scope"]
    restored = store.get("restored")
    inventory = restored["inventory"]
    proof = store.get("isolation")
    require(
        proof == budget.approved(store.root / "fleet", "isolation"),
        "missing signed restoration evidence",
    )
    fields(
        scope,
        branch="independent",
        host=proof["boot"],
        isolation=digest(proof),
        clock=proof["clock"],
    )
    fields(
        doc,
        purpose="independent",
        cut_id=digest(inventory["cut"]),
        cut=inventory["cut"],
    )
    require(
        restored["isolation"] == scope["isolation"]
        and digest(inventory) == proof["manifest"]
        and proof["issued_ns"]
        <= doc["issued_ns"]
        < doc["expires_ns"]
        <= proof["expires_ns"],
        "changed detached inputs or isolation window",
    )
    require(("unit" in scope) != ("model" in scope), "ambiguous detached scope")
    if "unit" in scope:
        from .workload import exercise

        fields(
            scope,
            unit=exercise()[0],
            case=inventory["decision"],
            restored=digest(restored),
        )
        return "trace"
    from .gates import _release

    trace = store.get("trace")
    fields(scope, model="M2", trace=digest(trace))
    release = _release(store, doc["release"])
    fields(release, scope=scope)
    require(
        trace["completed_ns"] <= release["at"] <= doc["issued_ns"],
        "detached grant before trace or release",
    )
    return "R08/1"


def _pointer(folder, pair):
    return authority.verify(
        folder, "current", bytes.fromhex(pair["raw"]), bytes.fromhex(pair["signature"])
    )


def _advance(store, doc, decision_id, stage, at, live):
    """Archive each exact signed pointer at first live use. Reject holes and rollback."""
    folder = store.root / "fleet"
    seq = doc["sequence"]
    require(budget.natural(seq), "detached decision sequence")
    prefix = "current-history"
    history = store.base / prefix
    names = {path.name for path in history.iterdir()} if history.exists() else set()
    length = len(names)
    require(
        names == {str(i + 1) for i in range(length)}
        and (seq in (length, length + 1) if live else seq <= length),
        "superseded or discontinuous detached history",
    )
    previous = None
    prior_time = 0
    prior_stage = None
    selected = None
    for i in range(1, max(length, seq) + 1):
        key = f"{prefix}/{i}"
        if i == seq and live:
            pair = {
                "raw": (folder / "current.json").read_bytes().hex(),
                "signature": (folder / "current.sig").read_bytes().hex(),
            }
            if i <= length:
                require(pair == store.get(key), "conflicting current authority")
        else:
            pair = store.get(key)
        row = _pointer(folder, pair)
        fields(
            row,
            purpose="current",
            sequence=i,
            previous=previous,
            cut_id=doc["cut_id"],
            isolation=doc["scope"]["isolation"],
        )
        require(
            row["stage"] in ("trace", "R08/1")
            and (i != 1 or row["stage"] == "trace")
            and not (prior_stage == "R08/1" and row["stage"] == "trace")
            and prior_time < row["issued_ns"],
            "detached scope order",
        )
        if i == seq:
            fields(row, stage=stage, decisions={doc["scope"]["stratum"]: decision_id})
            require(
                doc["issued_ns"] <= row["issued_ns"] <= at < doc["expires_ns"],
                "detached pointer outside grant",
            )
            selected = row
            if i > length:
                store.put(key, pair)
        elif i == seq + 1:
            require(at < row["issued_ns"], "superseded detached evidence")
        previous, prior_time, prior_stage = digest(row), row["issued_ns"], row["stage"]
    return selected


def current(folder: Path, doc, decision_id, *, live, at):
    """Historic reads require the retained generation, never a new live signature."""
    store = Store(folder.parent, "production", exercise=True)
    stage = _scope(store, doc)
    if live:
        from . import host

        fields(doc["scope"], clock=store.clock(), host=host._boot())
        with store.writer("current-history"):
            return _advance(store, doc, decision_id, stage, at, live)
    return _advance(store, doc, decision_id, stage, at, live)
