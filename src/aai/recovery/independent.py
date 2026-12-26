"""Restoration of the two preselected workloads on separate physical media.

An external custodian supplies the signed isolation statement. It must bind the
primary device identities, restored device identities, the detached host boot,
the copy manifest and the disconnection evidence. Local disk checks supplement
that attestation. They cannot establish the independence of a storage backend.
Restore the original logical paths and file metadata from the physical image.
Keep the restored primary records read-only. Only the exercise branch and
its separate diagnostic journal receive new observations.
"""

from hashlib import sha256
from pathlib import Path
from time import time_ns

from .. import admission
from ..design import read_design, require
from ..evidence import read
from ..journal import Journal
from ..lineage import digest, fields, pins
from ..sealed import open_case
from ..worker import Worker
from . import commands, gates, host, inputs, workload
from .store import Store

_DIAGNOSTIC = ("mooc", "M1", 27611)
_BLOCK = "R08/1"
_TRANSFER = (
    "assessment",
    "inputs/M2/warm",
    "inputs/M2/projection",
    "inputs/M2/sizing",
    "inputs/M2/ready",
)


def _disk(device):
    """Use persistent device identifiers. Kernel major and minor numbers are reusable."""
    disk = device.resolve()
    if (disk / "partition").exists():
        disk = disk.parent
    for name in ("wwid", "device/wwid", "device/serial"):
        path = disk / name
        if path.is_file() and (identity := path.read_text().strip()):
            return digest(identity)
    return None


def _media(proof, paths):
    primary = set(proof["primary_disks"])
    restored = set(proof["restored_disks"])
    pins(*primary, *restored)
    require(
        primary and restored and primary.isdisjoint(restored),
        "independent physical volumes",
    )
    visible = {_disk(p) for p in Path("/sys/class/block").iterdir()}
    require(
        primary.isdisjoint(visible) and restored <= visible,
        "primary present or restored device missing",
    )
    for path in paths:
        device = host._mount(path.resolve(strict=True))["device"]
        require(
            _disk(Path("/sys/dev/block") / device) in restored,
            "dependency outside restored media",
        )


def _attestation(store):
    """Require the custodian's live, branch-specific attestation without issuing one."""
    require(
        store.namespace == "production" and store.branch == "independent",
        "production physical restoration only",
    )
    proof = store.get("isolation")
    clock = store.clock()
    fields(
        proof,
        schema="n04-physical-copy-v1",
        clock=clock,
        version=store.version,
        keys=list(workload.exercise()),
        primary_unavailable=True,
        boot=host._boot(),
    )
    pins(proof["disconnection"], proof["manifest"])
    require(
        clock["start_ns"]
        <= proof["issued_ns"]
        <= time_ns()
        < proof["expires_ns"]
        <= clock["deadline_ns"],
        "expired physical isolation",
    )
    _media(proof, [store.root, store.base])
    return digest(proof)


def authorize(store):
    """Recheck the signed source manifest at release and during acquisition."""
    isolation = _attestation(store)
    receipt = store.get("restored")
    inventory = receipt["inventory"]
    proof = store.get("isolation")
    require(
        receipt["isolation"] == isolation
        and digest(inventory) == proof["manifest"]
        and inventory["code"] == sha256(Path(__file__).read_bytes()).hexdigest(),
        "unknown restore point or changed exercise implementation",
    )
    return isolation


def _paths(root):
    """Only restored course and inherited dependencies are eligible for readback."""
    inventory = read(root / "evidence/inventory.json")
    db = Path(read(root / "sources/mooc.json")["identity"]["database"][0])
    fixed = [
        root / "n03/production",
        root / "n04/production/primary",
        root / "admissions",
        root / "evidence",
        root / "sources",
        db,
        Path(inventory["freeze_directory"]),
        Path(inventory["registry"]),
    ]
    return [*fixed, *(Path(p) for p in inventory["stores"] if Path(p).exists())]


def _diagnosis(worker):
    target = worker.units[workload.exercise()[0]]
    series = worker.read(target)
    return digest(
        [
            series.key,
            series.mapping,
            series.pre,
            series.post,
            series.exposures,
            sorted(series.boundaries.items()),
        ]
    )


def _comparison(store):
    rows = [r for r in commands.verify(store, _BLOCK) if r["eligible"]]
    require(
        len(rows) == 4
        and {r["slot"] for r in rows} == set(workload.exercise()[1:])
        and len({r["block_id"] for r in rows}) == 1
        and all(r["audit"] for r in rows),
        "missing or ineligible preselected comparison",
    )
    return {r["slot"]: r["semantic"] for r in rows}


def _copy_records(primary, target=None):
    records = {}
    for key in _TRANSFER:
        binary = key.endswith("/warm")
        body = primary.get(key, binary=binary)
        records[key] = sha256(body).hexdigest() if binary else digest(body)
        if target is not None:
            if not target.has(key):
                target.put(key, body, binary=binary)
            require(
                target.get(key, binary=binary) == body, "substituted restoration input"
            )
    return records


def _inventory(primary, disks, target=None):
    """Inventory the approved primary evidence for the external transfer record."""
    require(
        primary.namespace == "production" and primary.branch == "primary",
        "unrecognized source",
    )
    case = open_case(primary.root, _DIAGNOSTIC)
    reader = Worker(read_design(), case, primary.journal, readonly=True)
    return {
        "primary_disks": sorted(disks),
        "code": sha256(Path(__file__).read_bytes()).hexdigest(),
        "diagnosis": _diagnosis(reader),
        "decision": case.key,
        "comparison": _comparison(primary),
        "records": _copy_records(primary, target),
    }


def manifest(primary):
    """Before transfer, bind the required observations to their physical disks."""
    devices = {
        host._mount(p.resolve(strict=True))["device"]
        for p in (primary.root, *_paths(primary.root))
    }
    disks = {_disk(Path("/sys/dev/block") / device) for device in devices}
    require(disks and None not in disks, "unidentified primary device")
    return _inventory(primary, disks)


def prepare(root):
    """Rebind verified input copies. Neither release nor host qualification transfers."""
    store = Store(root, "production", exercise=True)
    isolation = _attestation(store)
    with host.shared(root), store.writer("restore"), store.cost("restore"):
        proof = store.get("isolation")
        _media(proof, _paths(root))
        original = Store(root, "production")
        inventory = _inventory(original, proof["primary_disks"], store)
        require(digest(inventory) == proof["manifest"], "restored manifest differs")
        receipt = {"isolation": isolation, "inventory": inventory}
        require(
            store.once("restored", lambda: receipt) == receipt,
            "conflicting restoration",
        )
        require(isolation == authorize(store), "changed isolation")
        return digest(receipt)


def _rerun_trace(store, isolation):
    decision = read(admission.decision_path(store.root, _DIAGNOSTIC))
    case = admission.consume(store.root, decision, "diagnosis")
    journal = Journal(store.root, "production")
    journal.base = store.root / "n03-independent" / "production"
    journal.secret = journal.sign(b"independent/" + isolation.encode("ascii"))
    worker = Worker(read_design(), case, journal)
    target = worker.units[workload.exercise()[0]]
    for key in (*target.parents, target.key):
        worker.execute(worker.units[key])
    return case.key, _diagnosis(worker)


def run(root):
    """Repeat the registered trace and block only after independent host release."""
    store = Store(root, "production", exercise=True)
    isolation = authorize(store)
    receipt = store.get("restored")
    expected = receipt["inventory"]
    proof = store.get("isolation")
    with store.writer("exercise"), store.cost("physical recovery"):
        with host.shared(root):
            _media(proof, _paths(root))
            case = inputs.projection(store, "M2")
            gates.check(store, case, inputs.ready(store, case), active=True)
            require(not store.has("outcome"), "exercise already complete")
            decision, diagnosis = _rerun_trace(store, isolation)
            require(
                decision == expected["decision"] and diagnosis == expected["diagnosis"],
                "diagnostic recovery differs",
            )
        commands.execute(store, _BLOCK)
        comparison = _comparison(store)
        require(
            comparison == expected["comparison"] and isolation == authorize(store),
            "policy recovery or isolation differs",
        )
        return store.put(
            "outcome",
            {
                "restored": digest(receipt),
                "diagnosis": diagnosis,
                "comparison": comparison,
                "completed_ns": time_ns(),
            },
        )
