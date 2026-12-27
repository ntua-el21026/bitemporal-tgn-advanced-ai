"""Restoration of the two preselected workloads on separate physical media.

The selected authority supplies the signed isolation statement. It binds the
primary device identities, restored device identities, the detached host boot,
the copy manifest and the disconnection evidence. Local disk checks supplement
that attestation. They cannot establish the independence of a storage backend.
Restore the original logical paths and file metadata from the physical image.
Keep the restored primary records read-only. Only the exercise branch and
its separate diagnostic journal receive new observations.
"""

import errno
from hashlib import sha256
from pathlib import Path
from time import time_ns
from uuid import UUID

from .. import admission
from ..campaign import limit
from ..design import read_design, require
from ..evidence import current_summary, read
from ..fleet import authority, budget, capsule, continuation
from ..journal import Journal
from ..lineage import digest, fields, pins
from ..sealed import open_case
from ..worker import Worker
from . import acceptance, commands, detached, gates, host, inputs, workload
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


def _whole_disk(device):
    disk = device.resolve(strict=True)
    return disk.parent if (disk / "partition").exists() else disk


def _gce_witness(disk):
    """Match one Google SCSI Persistent Disk to its current udev GPT record."""
    require(
        (disk / "device/vendor").read_text().strip() == "Google"
        and (disk / "device/model").read_text().strip() == "PersistentDisk",
        "unsupported Google storage",
    )
    number = (disk / "dev").read_text().strip()
    require(_whole_disk(Path("/sys/dev/block") / number) == disk, "device changed")
    path = Path("/run/udev/data") / ("b" + number)
    info = path.stat()
    require(
        info.st_uid == 0 and not info.st_mode & 0o022 and not path.is_symlink(),
        "untrusted udev metadata",
    )
    values = {}
    for line in path.read_text().splitlines():
        if line.startswith("E:ID_"):
            key, value = line[2:].split("=", 1)
            require(key not in values, "ambiguous disk metadata")
            values[key] = value
    fields(
        values,
        ID_VENDOR="Google",
        ID_MODEL="PersistentDisk",
        ID_SCSI="1",
        ID_PART_TABLE_TYPE="gpt",
    )
    table = UUID(values["ID_PART_TABLE_UUID"])
    require(
        table.int and str(table) == values["ID_PART_TABLE_UUID"].lower(), "GPT UUID"
    )
    return digest(["gce-pd-gpt-v1", str(table)])


def _disk(device, gce_pd=None):
    """Use persistent device identifiers. Kernel major and minor numbers are reusable."""
    disk = _whole_disk(device)
    for name in ("wwid", "device/wwid", "device/serial"):
        path = disk / name
        try:
            if path.is_file() and (identity := path.read_text().strip()):
                require(gce_pd is None, "native disk identity available")
                return digest(identity)
        except OSError as exc:
            if gce_pd is None or name != "device/wwid" or exc.errno != errno.EINVAL:
                raise
    if gce_pd is None:
        return None
    # A GPT UUID may be cloned. Require a separately attested provider ID
    # and reject extra media, including another copy with the same UUID.
    physical = {
        _whole_disk(entry)
        for entry in Path("/sys/class/block").iterdir()
        if not entry.resolve(strict=True).is_relative_to("/sys/devices/virtual/block")
    }
    require(physical == {disk}, "expected one physical controller or restore volume")
    fields(gce_pd, witness=_gce_witness(disk))
    return authority.gce_disk(gce_pd)


def _media(proof, paths, primary_pd=None):
    primary = set(proof["primary_disks"])
    restored = set(proof["restored_disks"])
    pins(*primary, *restored)
    require(
        primary and restored and primary.isdisjoint(restored),
        "independent physical volumes",
    )
    devices = {host._mount(path.resolve(strict=True))["device"] for path in paths}
    if primary_pd is None:
        require("restored_gce_pd" not in proof, "unexpected volume binding")
        visible = {_disk(p) for p in Path("/sys/class/block").iterdir()} - {None}
    else:
        pd = proof["restored_gce_pd"]
        require(
            primary == {authority.gce_disk(primary_pd)}
            and restored == {authority.gce_disk(pd)}
            and primary_pd["volume"] != pd["volume"]
            and primary_pd["witness"] != pd["witness"],
            "unverified or overlapping Google volumes",
        )
    mounted = {
        _disk(Path("/sys/dev/block") / device, proof.get("restored_gce_pd"))
        for device in devices
    }
    require(mounted <= restored, "dependency outside restored media")
    if primary_pd is not None:
        # _disk checks every physical device on this single-volume route.
        visible = mounted
    require(
        primary.isdisjoint(visible) and restored <= visible,
        "primary present or restored device missing",
    )
    return visible


def _attestation(store, proof=None):
    """Require live, branch-specific isolation before copying or issuing."""
    require(
        store.namespace == "production" and store.branch == "independent",
        "production physical restoration only",
    )
    if proof is None:
        proof = store.get("isolation")
    require(
        proof == budget.approved(store.root / "fleet", "isolation"),
        "missing isolation authority",
    )
    clock = store.clock()
    fields(
        proof,
        schema="n04-physical-copy-v2",
        branch=store.branch,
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
        <= limit(clock),
        "expired physical isolation",
    )
    outputs = [store.root, store.base]
    if detached.single(clock):
        outputs.extend(
            [store.root / "n03-independent", store.root / "fleet/detached-decisions"]
        )
        originals = _paths(store.root)
        permit = authority.activation(store.root / "fleet")
        pd = permit["hosts"][authority.role(permit, "controller")].get("gce_pd")
        visible = _media(proof, outputs + originals, pd)
        detached.permissions(originals, outputs)
        detached.evidence(store.root / "fleet", proof, visible, time_ns())
    else:
        _media(proof, outputs)
    return digest(proof)


def supervise_setup(store, operation):
    """Guard prerequisites under the signed isolation window before a grant exists."""
    from ..fleet.deadline import guarded

    require(
        store.namespace == "production" and store.branch == "independent",
        "restored prerequisites",
    )
    proof = budget.approved(store.root / "fleet", "isolation")
    clock = store.clock()
    fields(proof, clock=clock, branch="independent", version=store.version)
    close = min(
        limit(clock),
        proof["expires_ns"],
    )
    stop = close - clock["close_ns"]
    require(proof["issued_ns"] <= time_ns() < stop, "isolation preparation expired")
    return guarded(lambda: operation(proof), stop, close)


def authorize(store):
    """Recheck the signed source manifest at release and during acquisition."""
    isolation = _attestation(store)
    return _check_manifest(store, isolation, store.get("restored"))


def _check_manifest(store, isolation, receipt):
    from ..fleet.deadline import check_write

    inventory = receipt["inventory"]
    proof = store.get("isolation")
    require(
        receipt["isolation"] == isolation
        and digest(inventory) == proof["manifest"]
        and inventory["publication"] == acceptance.cut(store)
        and inventory["paths"] == _logical_paths(store.root)
        and inventory["code"] == sha256(Path(__file__).read_bytes()).hexdigest(),
        "unknown restore point or changed exercise implementation",
    )
    if not detached.single(proof["clock"]):
        _media(proof, _paths(store.root))
    check_write()
    return isolation


def _paths(root):
    """Only restored course and inherited dependencies are eligible for readback."""
    case = digest(read(admission.decision_path(root, _DIAGNOSTIC)))
    folder = root / "n03/production/members" / case
    source = root / "sources/mooc.json"
    db = Path(current_summary(root / "sources", "mooc")["identity"]["database"][0])
    chain = authority.chain(root / "fleet")
    extra = []
    if authority.single(root / "fleet"):
        from ..sources import _sealed

        _sealed(db)
        _sealed(root / "fleet/control.sqlite")
        extra = [
            root / "n03/production/authority.key",
            root / "n03/production/clock",
            root / "fleet/measurements",
            root / "fleet/placements",
            *detached.originals(root / "fleet"),
        ]
    if "continuation" in authority.recorded(root):
        extra.append(root / "fleet" / continuation.FILE)
    return [
        root / "n03/production",
        root / "n04/production/primary",
        root / "admissions",
        root / "fleet/control.sqlite",
        root / "sources/index.json",
        root / "fleet/decisions",
        *(root / "fleet" / name for name in chain),
        *extra,
        source,
        db,
        folder / "manifest",
        folder / "state",
        folder / "events",
    ]


def _logical_paths(root):
    # The physical copy uses the same absolute names on a disconnected host.
    return [str(p.resolve(strict=True)) for p in _paths(root)]


def _diagnosis(worker):
    target = worker.units[workload.exercise()[0]]
    return diagnosis_pin(worker.read(target))


def diagnosis_pin(series):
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


def _comparison(store, *, release=None, decision=None):
    rows = [r for r in commands.verify(store, _BLOCK) if r["eligible"]]
    require(
        len(rows) == 4
        and {r["slot"] for r in rows} == set(workload.exercise()[1:])
        and len({r["block_id"] for r in rows}) == 1
        and all(r["audit"] for r in rows),
        "missing or ineligible preselected comparison",
    )
    if store.branch == "independent":
        for row in rows:
            fields(row, release=release, decision=decision, publication="independent")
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
    reader = continuation.reader(
        primary.root, read_design(), case, primary.journal, readonly=True
    )
    assessment = primary.get("assessment")
    continuation.verification(primary.root, assessment, original=True)
    diagnosis = _diagnosis(reader)
    if "continuation" in assessment:
        fields(assessment["continuation"], diagnosis=diagnosis)
    cut = acceptance.cut(primary)
    comparison = _comparison(primary)
    require(cut == acceptance.cut(primary), "concurrent primary publication")
    extra = {}
    if authority.single(primary.root / "fleet"):
        extra = detached.inventory(primary, cut, target)
    return {
        **extra,
        "publication": cut,
        "primary_disks": sorted(disks),
        "paths": _logical_paths(primary.root),
        "capsule": digest(capsule.manifest(primary.journal, case.key)),
        "code": sha256(Path(__file__).read_bytes()).hexdigest(),
        "diagnosis": diagnosis,
        "decision": case.key,
        "comparison": comparison,
        "records": _copy_records(primary, target),
    }


def manifest(primary):
    """Before transfer, bind the required observations to their physical disks."""
    devices = {
        host._mount(p.resolve(strict=True))["device"]
        for p in (primary.root, *_paths(primary.root))
    }
    pd = None
    if authority.single(primary.root / "fleet"):
        permit = authority.activation(primary.root / "fleet")
        pd = permit["hosts"][authority.role(permit, "controller")].get("gce_pd")
    disks = {_disk(Path("/sys/dev/block") / device, pd) for device in devices}
    require(disks and None not in disks, "unidentified primary device")
    return _inventory(primary, disks)


def prepare(root):
    """Rebind verified input copies. Neither release nor host qualification transfers."""
    store = Store(root, "production", exercise=True)
    return supervise_setup(store, lambda proof: _prepare(store, proof))


def _prepare(store, proof):
    root = store.root
    isolation = _attestation(store, proof) if authority.single(root / "fleet") else None
    with host.shared(root), store.writer("restore"), store.cost("restore"):
        require(store.once("isolation", lambda: proof) == proof, "isolation conflict")
        if isolation is None:
            isolation = _attestation(store)
            _media(proof, _paths(root))
        original = Store(root, "production")
        inventory = _inventory(original, proof["primary_disks"], store)
        require(digest(inventory) == proof["manifest"], "restored manifest differs")
        receipt = {"isolation": isolation, "inventory": inventory}
        require(isolation == _attestation(store), "changed isolation")
        _check_manifest(store, isolation, receipt)
        require(
            store.once("restored", lambda: receipt) == receipt,
            "conflicting restoration",
        )
        return digest(receipt)


def _journal(store, isolation):
    journal = Journal(store.root, "production")
    journal.base = store.root / "n03-independent" / "production"
    journal.secret = journal.sign(b"independent/" + isolation.encode("ascii"))
    return journal


def trace_scope(store):
    """The diagnostic and timing routes may require different interpreters."""
    isolation = authorize(store)
    restored = store.get("restored")
    inventory = restored["inventory"]
    key = inventory["decision"]
    source = capsule.manifest(store.journal, key)
    require(digest(source) == inventory["capsule"], "changed restored capsule")
    clock = store.clock()
    if detached.single(clock):
        detached.runtime(store, digest(source["decision"]["runtime"]))
    return {
        "branch": store.branch,
        "namespace": store.namespace,
        "version": store.version,
        "isolation": isolation,
        "restored": digest(restored),
        "assessment": digest(store.get("assessment")),
        "publication": inventory["publication"],
        "case": key,
        "host": host._boot(),
        "runtime": source["decision"]["runtime"],
        "clock": clock,
        "unit": workload.exercise()[0],
        "stratum": digest([isolation, key, "trace"]),
    }


def trace(root, *, decision):
    """Run M1 only. The new authenticated trace stays on the independent branch."""
    store = Store(root, "production", exercise=True)
    from ..fleet.deadline import guarded

    # Establish the outer deadline before opening restored inputs.
    pins(decision)
    prefix = "detached-decisions/" if detached.single(store.clock()) else "decisions/"
    scope = budget.approved(root / "fleet", prefix + decision)["scope"]
    proof = budget.verify(root, scope, decision, time_ns(), live=True)
    fields(proof, purpose="independent")
    clock = store.clock()
    fields(scope, branch="independent", clock=clock, unit=workload.exercise()[0])
    stop, close = budget.independent_window(proof, store.get("isolation"))
    return guarded(lambda: _trace(store, decision, stop), stop, close)


def _trace(store, decision, stop):
    root = store.root
    with host.shared(root), store.writer("trace"), store.cost("restored trace"):
        scope = trace_scope(store)
        issued = time_ns()
        proof = budget.verify(root, scope, decision, issued, live=True)
        require(
            proof["cut"]["assessment"] == digest(store.get("assessment"))
            and budget.independent_window(proof, store.get("isolation"))[0] == stop,
            "different detached assessment or cutoff",
        )
        require(
            proof["overheads"]["independent"]["pending"] > 0,
            "physical recovery unbudgeted",
        )
        require(not store.has("trace"), "trace already complete")
        isolation = scope["isolation"]
        case = capsule.install(
            store.journal, scope["case"], "/".join(map(str, _DIAGNOSTIC))
        )
        worker = Worker(read_design(), case, _journal(store, isolation))
        target = worker.units[scope["unit"]]
        for key in (*target.parents, target.key):
            require(time_ns() < stop, "late independent operation")
            worker.execute(worker.units[key])
        diagnosis = _diagnosis(worker)
        expected = store.get("restored")["inventory"]
        require(
            diagnosis == expected["diagnosis"] and isolation == authorize(store),
            "diagnostic recovery differs",
        )
        row = {
            "scope": scope,
            "decision": decision,
            "issued": issued,
            "diagnosis": diagnosis,
            "completed_ns": time_ns(),
            "cutoff_ns": stop,
        }
        pin = store.put("trace", row)
        store.put("trace-completion", {"trace": digest(row), "durable_ns": time_ns()})
        return pin


def _restored_trace(store):
    """Reopen the independent diagnostic evidence without importing its runtime."""
    row = store.get("trace")
    scope = trace_scope(store)
    fields(row, scope=scope)
    proof = budget.verify(store.root, scope, row["decision"], row["issued"], live=False)
    require(
        row["issued"]
        <= row["completed_ns"]
        < row["cutoff_ns"]
        == budget.independent_window(proof, store.get("isolation"))[0],
        "late restored trace",
    )
    receipt = store.get("trace-completion")
    fields(receipt, trace=digest(row))
    require(
        row["completed_ns"] <= receipt["durable_ns"] < row["cutoff_ns"]
        and all(
            (store.base / key).stat().st_ctime_ns < row["cutoff_ns"]
            for key in ("trace", "trace-completion")
        ),
        "late or incomplete detached trace",
    )
    case = open_case(store.root, _DIAGNOSTIC)
    reader = Worker(
        read_design(), case, _journal(store, scope["isolation"]), readonly=True
    )
    require(
        case.key == scope["case"]
        and row["diagnosis"]
        == _diagnosis(reader)
        == store.get("restored")["inventory"]["diagnosis"],
        "restored trace evidence",
    )
    return digest(row)


def run(root, *, release, decision):
    """Run the separately authorized M2 block against the restored evidence."""
    store = Store(root, "production", exercise=True)
    from ..fleet.deadline import guarded

    grant = gates.grant(store, _BLOCK, release, decision, time_ns(), live=True)
    close = grant["deadline_ns"]
    stop = close - grant["reserve_ns"]
    return guarded(
        lambda: _exercise(store, release, decision, stop), stop, close, sessions=True
    )


def _exercise(store, release, decision, stop):
    def current():
        grant = gates.grant(store, _BLOCK, release, decision, time_ns(), live=True)
        require(grant["deadline_ns"] - grant["reserve_ns"] == stop, "changed cutoff")

    root = store.root
    current()
    with store.writer("exercise"), store.cost("physical recovery"):
        with host.shared(root):
            isolation = authorize(store)
            receipt = store.get("restored")
            trace_id = _restored_trace(store)
            case = inputs.projection(store, "M2")
            gates.check(
                store, case, inputs.ready(store, case), active=True, release=release
            )
            require(
                not store.has("outcome") and not store.has("completion"),
                "exercise outcome already recorded",
            )
        again = commands.execute(store, _BLOCK, release=release, decision=decision)
        if again:
            return {"status": "disturbed", "replacement_requires_new_grant": True}
        with host.shared(root):
            current()
            comparison = _comparison(store, release=release, decision=decision)
            require(
                comparison == receipt["inventory"]["comparison"]
                and isolation == authorize(store),
                "policy recovery or isolation differs",
            )
            current()
            payload = {
                "restored": digest(receipt),
                "trace": trace_id,
                "release": release,
                "decision": decision,
                "comparison": comparison,
                "completed_ns": time_ns(),
                "cutoff_ns": stop,
            }
            pin = store.put("outcome", payload)
            # Only attest durability after both file and directory synchronization.
            current()
            store.put(
                "completion", {"outcome": digest(payload), "durable_ns": time_ns()}
            )
            completed(store)
            return pin


def completed(store):
    """Read an independent comparison. An outcome alone is partial evidence."""
    require(store.branch == "independent", "not a detached comparison")
    receipt = store.get("completion")
    payload = store.get("outcome")
    fields(receipt, outcome=digest(payload))
    grant = gates.grant(
        store,
        _BLOCK,
        payload["release"],
        payload["decision"],
        receipt["durable_ns"],
        live=False,
    )
    stop = grant["deadline_ns"] - grant["reserve_ns"]
    require(
        stop == payload["cutoff_ns"]
        and payload["completed_ns"] <= receipt["durable_ns"] < stop
        and all(
            (store.base / key).stat().st_ctime_ns < stop
            for key in ("outcome", "completion")
        ),
        "late detached receipt",
    )
    return payload
